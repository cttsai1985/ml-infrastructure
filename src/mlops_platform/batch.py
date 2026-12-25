"""Observed batch execution with immutable resume checks and explicit quality gates.

This trusted-host runner controls Docker. It does not deploy a serving endpoint,
retry model fitting, or interpret a passed research gate as production approval.
"""

import fcntl
import hashlib
import json
import math
import os
import re
import subprocess
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

from prefect import flow, task
from prefect.runtime import flow_run
from prefect.settings import (
    PREFECT_API_AUTH_STRING,
    PREFECT_API_URL,
    PREFECT_SERVER_ALLOW_EPHEMERAL_MODE,
    temporary_settings,
)

from mlops_platform.registry import validate_project_id


def digest(path):
    result = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(block)
    return result.hexdigest()


def canonical(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def write_json(path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.chmod(0o600)
    temporary.replace(path)


def confined(root, relative):
    candidate = (root / relative).resolve()
    if not candidate.is_relative_to(root.resolve()) or candidate == root.resolve():
        raise ValueError("Artifact path escapes its root")
    return candidate


def fingerprints(root, names, verified=None):
    result = {}
    if verified is None:
        verified = {}
    for name in names:
        path = confined(root, name)
        if not path.is_file():
            raise ValueError(f"Required regular artifact missing: {name}")
        if path not in verified:
            verified[path] = digest(path)
        result[name] = verified[path]
    return result


def without_deadlines(config):
    stages = [
        {k: v for k, v in stage.items() if k != "timeout_seconds"} for stage in config["stages"]
    ]
    return {**config, "stages": stages}


def validate_config(config):
    if config.get("schema_version") != 1:
        raise ValueError("Unsupported batch configuration")
    validate_project_id(config["project_id"])
    name = config.get("flow_name", config["project_id"])
    if not isinstance(name, str) or not name.strip() or len(name) > 128 or not name.isprintable():
        raise ValueError("Provide a printable client-owned flow name of at most 128 characters")
    if not 0 < config.get("cpus", 4) <= 8:
        raise ValueError("CPU allocation must be at most eight cores")
    if not re.fullmatch(r"(?:[1-9]|1[0-6])g", config.get("memory", "4g")):
        raise ValueError("Memory allocation must be between 1g and 16g")
    if not config.get("owner") or not config.get("input_files"):
        raise ValueError("Specify the operator and input files")
    if not isinstance(config["input_files"], list) or not all(
        isinstance(item, str) and item for item in config["input_files"]
    ):
        raise ValueError("input_files must be a list of non-empty strings")
    if not re.fullmatch(r"(?:[a-z0-9][a-z0-9._/:-]*@sha256:|sha256:)[0-9a-f]{64}", config["image"]):
        raise ValueError("Pin the Docker image by immutable digest")
    network = config.get("network", "none")
    if (
        not isinstance(network, str)
        or network == "host"
        or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", network)
    ):
        raise ValueError("Use none or a named Docker network other than host")
    names = set()
    gated = False
    for stage in config["stages"]:
        name = stage["name"]
        if not re.fullmatch(r"[a-z][a-z0-9-]*", name) or name in names:
            raise ValueError("Stage names must be unique stable IDs")
        if name in {"manifest", "status", "incident"}:
            raise ValueError(f"Stage name {name} is reserved")
        names.add(name)
        outputs = stage.get("outputs", [])
        if not isinstance(outputs, list) or not all(isinstance(x, str) and x for x in outputs):
            raise ValueError("outputs must be a list of non-empty strings")
        checks = stage.get("checks", [])
        if not isinstance(checks, list):
            raise ValueError("Quality gate checks must be a list")
        for check in checks:
            if not isinstance(check, dict) or not all(
                isinstance(check.get(key), str) and check[key] for key in ("path", "metric")
            ):
                raise ValueError("Quality gate needs a path and metric")
            if "min" not in check and "max" not in check:
                raise ValueError("Quality gate requires a threshold")
            for key in ("min", "max"):
                if key in check:
                    value = check[key]
                    if type(value) not in (int, float) or not math.isfinite(value):
                        raise ValueError("Quality gate thresholds must be finite numbers")
        for artifact in stage_artifacts(stage):
            if Path(os.path.normpath(artifact)).is_relative_to(".batch-ops"):
                raise ValueError("Stage artifacts cannot use .batch-ops")
        kind = stage.get("kind", "container")
        if kind == "gate":
            if "timeout_seconds" in stage:
                raise ValueError("Quality gates do not support timeout_seconds")
            if stage.get("retries", 0):
                raise ValueError("Quality rejection is not retried")
            if not checks:
                raise ValueError("Quality gate needs checks")
            gated = True
        elif kind == "container":
            command = stage.get("command")
            if (
                not isinstance(command, list)
                or not command
                or any(not isinstance(x, str) or not x for x in command)
            ):
                raise ValueError("Use a command argument vector")
            if not 1 <= stage.get("timeout_seconds", 600) <= 86400:
                raise ValueError("Stage deadline must be between 1 and 86400 seconds")
            retries = stage.get("retries", 0)
            if not isinstance(stage.get("read_only", False), bool):
                raise ValueError("read_only must be a boolean")
            if stage.get("publishes_candidate") and retries:
                raise ValueError("Candidate publication cannot request retries")
            if retries not in (0, 1, 2) or (retries and not stage.get("read_only")):
                raise ValueError("Only explicitly read-only stages allow at most two retries")
            if stage.get("publishes_candidate") and not gated:
                raise ValueError("Candidate publication requires an earlier quality gate")
            if stage.get("publishes_candidate") and not outputs:
                raise ValueError("Candidate publication requires declared outputs")
        else:
            raise ValueError("Unsupported stage kind")
    if not names or not gated:
        raise ValueError("A batch workflow must include an explicit quality gate")


def event(state, name, **values):
    record = {"at": datetime.now(UTC).isoformat(), "event": name, **values}
    with (state / "events.jsonl").open("a") as stream:
        stream.write(json.dumps(record, sort_keys=True) + "\n")


class GateRejected(ValueError):
    def __init__(self, results):
        super().__init__("Quality gate rejected this candidate")
        self.results = results


def stage_artifacts(stage):
    return sorted(
        set(stage.get("outputs", [])) | {check["path"] for check in stage.get("checks", [])}
    )


def gate(output, checks):
    results = []
    for check in checks:
        value = json.loads(confined(output, check["path"]).read_text())
        for part in check["metric"].split("."):
            value = value[part]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("Quality gate expects a finite numeric metric")
        passed = math.isfinite(value)
        passed &= "min" not in check or value >= check["min"]
        passed &= "max" not in check or value <= check["max"]
        if "min" not in check and "max" not in check:
            raise ValueError("Quality gate requires a threshold")
        results.append({**check, "observed": value, "passed": bool(passed)})
    if not all(item["passed"] for item in results):
        raise GateRejected(results)
    return results


def container_absent(name):
    try:
        result = subprocess.run(
            ["docker", "ps", "-aq", "--filter", f"name=^{name}$"],
            capture_output=True,
            check=False,
            timeout=30,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return result.returncode == 0 and result.stdout is not None and not result.stdout.strip()


def container(stage, config, data, output, state, attempt, workflow_id, name=None):
    name = name or "mlops-batch-" + uuid.uuid4().hex[:20]
    log = state / f"{stage['name']}-attempt-{attempt}.log"
    arguments = [
        "docker",
        "run",
        "--name",
        name,
        "--rm",
        "--cpus",
        str(config.get("cpus", 4)),
        "--memory",
        config.get("memory", "4g"),
        "--memory-swap",
        config.get("memory", "4g"),
        "--pids-limit",
        "256",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges:true",
        "--network",
        config.get("network", "none"),
        "--label",
        f"mlops.project_id={config['project_id']}",
        "--env",
        f"PREFECT_FLOW_RUN_ID={workflow_id}",
        "--mount",
        f"type=bind,src={data},dst=/data,readonly",
        "--mount",
        f"type=bind,src={output},dst=/outputs" + (",readonly" if stage.get("read_only") else ""),
        "--mount",
        "type=tmpfs,dst=/outputs/.batch-ops",
    ]
    if stage.get("publishes_candidate"):
        manifest = json.loads((state / "manifest.json").read_text())
        frozen = next(s for s in manifest["config"]["stages"] if s["name"] == stage["name"])
        key = canonical({"output": str(output.resolve()), "manifest": manifest, "stage": frozen})
        arguments.extend(["--env", f"MLOPS_PUBLICATION_KEY={key}"])
    for key in ["MLFLOW_TRACKING_URI", "MLFLOW_TRACKING_USERNAME", "MLFLOW_TRACKING_PASSWORD"]:
        if key in os.environ and config.get("network", "none") != "none":
            arguments.extend(["--env", key])
    if config.get("entrypoint"):
        arguments.extend(["--entrypoint", config["entrypoint"]])
    arguments.extend([config["image"], *stage["command"]])
    try:
        with log.open("w") as stream:
            log.chmod(0o600)
            result = subprocess.run(
                arguments,
                stdout=stream,
                stderr=subprocess.STDOUT,
                timeout=stage.get("timeout_seconds", 600),
                check=False,
            )
        if result.returncode:
            raise RuntimeError(f"Container exited {result.returncode}; inspect private stage log")
    finally:
        # Exact uniquely named container only; also cleans up on deadline or cancellation.
        try:
            removal = subprocess.run(
                ["docker", "rm", "-f", name], capture_output=True, check=False, timeout=30
            )
        except (OSError, subprocess.SubprocessError):
            removal = None
        cleanup_failed = (removal is None or removal.returncode != 0) and not container_absent(name)
        if cleanup_failed:
            event(state, "container_cleanup_failed", stage=stage["name"], container=name)
    return {"private_log": log.name, "container_cleanup_failed": cleanup_failed}


@task(persist_result=False)
def run_stage(stage, config, data, output, state, workflow_id):
    data, output, state = Path(data), Path(output), Path(state)
    path = state / f"{stage['name']}.json"
    run_identity = (
        json.loads((state / "manifest.json").read_text())
        if (state / "manifest.json").exists()
        else None
    )
    stage_config = stage.copy()
    stage_config.pop("timeout_seconds", None)
    identity = canonical({"config": without_deadlines(config), "stage": stage_config})
    if path.exists():
        previous = json.loads(path.read_text())
        if previous.get("status") == "completed" and stage_artifacts(stage):
            if previous["identity"] != identity:
                # Older receipts included the original deadlines in both fields.
                frozen = run_identity["config"] if run_identity else config
                original = next((s for s in frozen["stages"] if s["name"] == stage["name"]), None)
                if (
                    without_deadlines(frozen) != without_deadlines(config)
                    or stage not in config["stages"]
                    or previous["identity"] != canonical({"config": frozen, "stage": original})
                ):
                    raise ValueError("Stage identity changed; use a new output directory")
            actual = fingerprints(output, stage_artifacts(stage))
            if actual != previous["outputs"]:
                raise ValueError("Completed stage outputs changed; refusing unsafe resume")
            event(state, "stage_reused", stage=stage["name"], prefect_flow_run_id=workflow_id)
            return previous
    if stage.get("kind") != "gate" and run_identity:
        if fingerprints(data, config["input_files"]) != run_identity["input_hashes"]:
            raise ValueError("Inputs changed during the workflow")
    if stage.get("publishes_candidate"):
        verified = {}
        for earlier in config["stages"]:
            if earlier["name"] == stage["name"]:
                break
            prior = json.loads((state / f"{earlier['name']}.json").read_text())
            if prior["status"] != "completed":
                raise ValueError("Publication requires completed earlier stages")
            actual = fingerprints(output, stage_artifacts(earlier), verified)
            if actual != prior["outputs"]:
                raise ValueError("Completed stage outputs changed before publication")
    attempt = 1
    if path.exists():
        attempt = json.loads(path.read_text()).get("attempt", 0) + 1
    receipt = {
        "stage": stage["name"],
        "identity": identity,
        "status": "running",
        "attempt": attempt,
        "prefect_flow_run_id": workflow_id,
        "started_at": datetime.now(UTC).isoformat(),
    }
    if stage.get("kind") != "gate":
        receipt["container"] = "mlops-batch-" + uuid.uuid4().hex[:20]
    write_json(path, receipt)
    event(
        state,
        "stage_started",
        stage=stage["name"],
        attempt=attempt,
        prefect_flow_run_id=workflow_id,
    )
    started = time.monotonic()
    try:
        if stage.get("kind") == "gate":
            before = fingerprints(output, stage_artifacts(stage))
            details = {"checks": gate(output, stage["checks"])}
            outputs = fingerprints(output, stage_artifacts(stage))
            if before != outputs:
                raise ValueError("Quality gate artifacts changed during evaluation")
        else:
            details = container(
                stage, config, data, output, state, attempt, workflow_id, receipt["container"]
            )
            outputs = fingerprints(output, stage_artifacts(stage))
        receipt.update(status="completed", outputs=outputs, **details)
    except BaseException as error:
        receipt.update(status="failed", error_type=type(error).__name__)
        if isinstance(error, GateRejected):
            receipt["checks"] = error.results
        event(
            state,
            "stage_failed",
            stage=stage["name"],
            error_type=type(error).__name__,
            attempt=attempt,
        )
        raise
    finally:
        if "container" in receipt:
            log = state / f"{stage['name']}-attempt-{attempt}.log"
            if log.is_file():
                receipt["log_bytes"] = log.stat().st_size
        receipt["elapsed_seconds"] = time.monotonic() - started
        receipt["finished_at"] = datetime.now(UTC).isoformat()
        write_json(path, receipt)
    event(state, "stage_completed", stage=stage["name"], attempt=attempt)
    return receipt


@flow(name="research-batch", persist_result=False)
def batch_flow(config, data, output):
    """Each stage is a separately observed task; rejected gates block later tasks."""
    state = Path(output) / ".batch-ops"
    workflow_id = str(flow_run.id)
    results = []
    incident_path = state / "incident.json"
    try:
        for stage in config["stages"]:
            result = run_stage.with_options(
                name=stage["name"],
                retries=0 if stage.get("publishes_candidate") else stage.get("retries", 0),
                retry_delay_seconds=1,
            )(stage, config, str(data), str(output), str(state), workflow_id)
            results.append(result)
        status = {
            "status": "completed",
            "prefect_flow_run_id": workflow_id,
            "stage_count": len(results),
        }
    except BaseException as error:
        status = {
            "status": "failed",
            "prefect_flow_run_id": workflow_id,
            "completed_stages": [result["stage"] for result in results],
            "failed_stage": stage["name"],
            "error_type": type(error).__name__,
            "owner": config["owner"],
            "recovery": (
                "Inspect the private stage log and incident. Fix the external fault and rerun "
                "with the same config except for deadlines. Changed inputs or completed outputs "
                "need a new directory. Partial training outputs need operator recovery."
            ),
        }
        if incident_path.exists():
            previous = json.loads(incident_path.read_text())
            incident_path.rename(state / f"incident-{previous['prefect_flow_run_id']}.json")
        write_json(incident_path, status)
        event(state, "workflow_failed", **status)
        raise
    finally:
        write_json(state / "status.json", status)
    if incident_path.exists():
        incident = json.loads(incident_path.read_text())
        if "resolved_at" not in incident:
            incident.update(resolved_at=datetime.now(UTC).isoformat(), resolved_by=workflow_id)
            write_json(incident_path, incident)
    event(state, "workflow_completed", **status)
    return status


def execute(config, data, output, confirm_republish=()):
    if not os.environ.get("PREFECT_API_URL"):
        raise ValueError("Set an explicitly approved Prefect API; ephemeral servers are disabled")
    validate_config(config)
    data, output = Path(data).resolve(), Path(output).resolve()
    if (
        not data.is_dir()
        or data.is_relative_to(output)
        or output.is_relative_to(data)
        or any("," in str(p) for p in [data, output])
    ):
        raise ValueError("Use separate data/output directories with Docker-safe paths")
    output.mkdir(parents=True, exist_ok=True)
    state = output / ".batch-ops"
    state.mkdir(mode=0o700, exist_ok=True)
    identity = {
        "config": config,
        "data": str(data),
        "input_hashes": fingerprints(data, config["input_files"]),
    }
    with (state / "lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        manifest = state / "manifest.json"
        if manifest.exists():
            saved = json.loads(manifest.read_text())
            saved["config"] = without_deadlines(saved["config"])
            if saved != {**identity, "config": without_deadlines(config)}:
                raise ValueError("Input/config identity changed; use a new output directory")
        else:
            write_json(manifest, identity)
        for stage in config["stages"]:
            path = state / f"{stage['name']}.json"
            if not path.exists():
                continue
            previous = json.loads(path.read_text())
            name = previous.get("container")
            status = previous.get("status")
            if name and (status != "completed" or previous.get("container_cleanup_failed")):
                if not container_absent(name):
                    raise RuntimeError(f"Cannot confirm container {name} is gone")
            if (
                stage.get("publishes_candidate")
                and status in ("running", "failed")
                and stage["name"] not in confirm_republish
            ):
                raise ValueError(
                    f"Check the tracker first. To retry use --confirm-republish {stage['name']}"
                )
        settings = {
            PREFECT_API_URL: os.environ["PREFECT_API_URL"],
            PREFECT_SERVER_ALLOW_EPHEMERAL_MODE: False,
        }
        if "PREFECT_API_AUTH_STRING" in os.environ:
            settings[PREFECT_API_AUTH_STRING] = os.environ["PREFECT_API_AUTH_STRING"]
        with temporary_settings(settings):
            return batch_flow.with_options(name=config.get("flow_name", config["project_id"]))(
                config, data, output
            )
