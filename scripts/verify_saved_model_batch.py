"""Verify a real saved-model batch with controlled faults in disposable infrastructure.

Requires authorized Iceberg data and a completed modern run; never fits a model.
Only the uniquely named test deployment is created and deleted.
"""

import argparse
import importlib.util
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

from mlops_platform.batch import digest, execute
from mlops_platform.registry import ensure_experiment


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


cleaning_up = False
pending_exit = None


def cancel(signum, frame):
    global pending_exit
    if pending_exit is None:
        pending_exit = SystemExit(128 + signum)
        if not cleaning_up:
            raise pending_exit


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--data", type=Path, required=True)
parser.add_argument("--model", type=Path, required=True)
parser.add_argument("--image", default="iceberg-lab:0.1")
parser.add_argument("--receipt", type=Path, default=Path(".local/batch-verification.json"))
args = parser.parse_args()
ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("manage", ROOT / "scripts/manage.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
project = "mlops-platform-smoke-" + uuid.uuid4().hex[:12]
state = ROOT / ".local" / project
ports = [m.free_port(), m.free_port()]
while ports[0] == ports[1]:
    ports[1] = m.free_port()
signal.signal(signal.SIGTERM, cancel)
signal.signal(signal.SIGHUP, cancel)
dependency = project + "-dependency"
dependency_started = False
m.initialize(state, project, *ports)
print("Isolated batch drill:", project)
try:
    m.compose(state, "build", "mlflow")
    m.compose(state, "up", "-d", "--wait", "--wait-timeout", "240")
    os.environ.pop("PREFECT_API_KEY", None)
    os.environ.update(
        PREFECT_API_URL=f"http://127.0.0.1:{ports[1]}/api",
        PREFECT_API_AUTH_STRING=(state / "secrets/prefect_auth_string").read_text().strip(),
        MLFLOW_TRACKING_URI=f"http://127.0.0.1:{ports[0]}",
        MLFLOW_TRACKING_USERNAME="platform",
        MLFLOW_TRACKING_PASSWORD=(state / "secrets/mlflow_password").read_text().strip(),
        PREFECT_SERVER_ALLOW_EPHEMERAL_MODE="false",
    )
    # This external integration drill supplies its own client contract.
    ensure_experiment(
        {"experiment_name": "kaggle/iceberg", "artifact_namespace": "projects/iceberg"}
    )
    image = subprocess.check_output(
        ["docker", "image", "inspect", args.image, "--format", "{{.Id}}"], text=True
    ).strip()
    data = args.data.resolve()
    original = args.model.resolve()
    net = project + "_clients"
    os.environ["MLFLOW_TRACKING_URI"] = "http://mlflow:5000"
    cfg = {
        "schema_version": 1,
        "project_id": "iceberg",
        "flow_name": "kaggle-iceberg",
        "owner": "repository maintainer",
        "image": image,
        "entrypoint": "python",
        "input_files": ["train.json", "test.json", "sample_submission.csv"],
        "network": net,
        "cpus": 4,
        "memory": "8g",
        "stages": [
            {
                "name": "verify-source-model",
                "command": [
                    "-m",
                    "iceberg.cli",
                    "verify",
                    "--run-dir",
                    "/outputs/model",
                    "--data",
                    "/data/train.json",
                ],
                "read_only": True,
                "retries": 1,
                "outputs": ["model/model.pt", "model/manifest.json"],
                "timeout_seconds": 60,
            },
            {
                "name": "evaluate",
                "command": [
                    "-c",
                    (
                        "import json;from pathlib import Path;from iceberg.runtime import evaluate;"
                        "Path('/outputs/evaluation.json').write_text(json.dumps(evaluate("
                        "Path('/outputs/model/model.pt'),Path('/data/train.json'),device='cpu')))"
                    ),
                ],
                "outputs": ["evaluation.json"],
                "timeout_seconds": 120,
            },
            {
                "name": "quality-gate",
                "kind": "gate",
                "checks": [
                    {"path": "evaluation.json", "metric": "validation_log_loss", "max": 0.3}
                ],
            },
            {
                "name": "dependency-check",
                "command": [
                    "-c",
                    "import urllib.request;urllib.request.urlopen('http://batch-dependency:8000',timeout=5).read()",
                ],
                "read_only": True,
                "retries": 1,
                "timeout_seconds": 20,
            },
            {
                "name": "predict",
                "command": [
                    "-m",
                    "iceberg.cli",
                    "predict",
                    "--checkpoint",
                    "/outputs/model/model.pt",
                    "--data",
                    "/data/test.json",
                    "--output",
                    "/outputs/submission.csv",
                    "--device",
                    "cpu",
                ],
                "outputs": ["submission.csv", "submission.receipt.json"],
                "timeout_seconds": 180,
            },
            {
                "name": "publish-candidate",
                "command": [
                    "-c",
                    (
                        "import json,os;from pathlib import Path;"
                        "from iceberg.tracking import track;"
                        "Path('/outputs/import.json').write_text(json.dumps(track("
                        "Path('/outputs/model'),os.environ['MLFLOW_TRACKING_URI'])))"
                    ),
                ],
                "publishes_candidate": True,
                "outputs": ["import.json"],
                "timeout_seconds": 120,
            },
        ],
    }
    output = state / "receipts" / "saved-model-batch"
    output.mkdir()
    shutil.copytree(original, output / "model")
    ops = output / ".batch-ops"
    try:
        execute(cfg, data, output)
    except Exception:
        if not (ops / "incident.json").exists():
            raise
        incident = json.loads((ops / "incident.json").read_text())
        if (
            incident["failed_stage"] != "dependency-check"
            or incident["error_type"] != "RuntimeError"
        ):
            raise
    else:
        raise RuntimeError("Expected dependency failure")
    require(
        not (output / "submission.csv").exists() and not (output / "import.json").exists(),
        "Dependency failure did not block prediction and publication",
    )
    evaluation = json.loads((ops / "evaluate.json").read_text())
    require(evaluation["attempt"] == 1, "Expected one evaluation")
    # Start isolated read-only dependency after the failed flow. It deliberately returns
    # one 503 before recovering, proving a bounded task retry against a transient fault.
    server = """from http.server import HTTPServer,BaseHTTPRequestHandler
class H(BaseHTTPRequestHandler):
 n=0
 def do_GET(self):
  H.n+=1;self.send_response(503 if H.n==1 else 200)
  self.end_headers();self.wfile.write(b'dependency ready')
HTTPServer(('0.0.0.0',8000),H).serve_forever()
"""
    dependency_started = True
    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--cpus",
            "0.25",
            "--memory",
            "64m",
            "--pids-limit",
            "64",
            "--read-only",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "--name",
            dependency,
            "--network",
            net,
            "--network-alias",
            "batch-dependency",
            "--entrypoint",
            "python",
            image,
            "-c",
            server,
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    # A TCP probe leaves the first HTTP request for the controlled 503.
    deadline = time.monotonic() + 30
    while subprocess.run(
        [
            "docker",
            "exec",
            dependency,
            "python",
            "-c",
            "import socket; socket.create_connection(('127.0.0.1', 8000), 1).close()",
        ],
        capture_output=True,
        timeout=5,
    ).returncode:
        require(time.monotonic() < deadline, "Dependency did not start")
        time.sleep(0.25)
    recovered = execute(cfg, data, output)
    require(recovered["status"] == "completed", "Recovery failed")
    evaluation = json.loads((ops / "evaluate.json").read_text())
    require(evaluation["attempt"] == 1, "Recovery repeated evaluation")
    attempts = json.loads((ops / "dependency-check.json").read_text())["attempt"]
    require(attempts == 4, "Expected four dependency attempts through recovery")
    resolved = json.loads((ops / "incident.json").read_text())
    require(resolved.get("resolved_by") == recovered["prefect_flow_run_id"], "Incident unresolved")
    # Third identical execution must reuse all stages and not create a new model run.
    reused = execute(cfg, data, output)
    prediction = json.loads((ops / "predict.json").read_text())
    publication = json.loads((ops / "publish-candidate.json").read_text())
    require(prediction["attempt"] == 1, "Prediction repeated")
    require(publication["attempt"] == 1, "Publication repeated")
    rechecked = json.loads((ops / "dependency-check.json").read_text())["attempt"]
    require(rechecked == attempts + 1, "Expected one more dependency check")
    rejected = state / "receipts" / "rejected-candidate"
    rejected.mkdir()
    shutil.copytree(original, rejected / "model")
    bad = json.loads(json.dumps(cfg))
    bad["stages"][2]["checks"][0]["max"] = 0.1
    try:
        execute(bad, data, rejected)
    except Exception:
        gate_path = rejected / ".batch-ops/quality-gate.json"
        if not gate_path.exists():
            raise
        gate = json.loads(gate_path.read_text())
        if gate["status"] != "failed" or gate["error_type"] != "GateRejected":
            raise
        (check,) = gate["checks"]
        require(check["passed"] is False and check["max"] == 0.1, "Unexpected gate result")
    else:
        raise RuntimeError("Expected gate rejection")
    require(
        not (rejected / "submission.csv").exists() and not (rejected / "import.json").exists(),
        "Gate rejection did not block prediction and publication",
    )
    # Verify exact ordered IDs without publishing rows.
    import csv

    with (data / "sample_submission.csv").open() as f:
        expected = [r["id"] for r in csv.DictReader(f)]
    with (output / "submission.csv").open() as f:
        actual = [r["id"] for r in csv.DictReader(f)]
    require(actual == expected and len(actual) == 8424, "Unexpected prediction IDs")
    # Read real persisted Prefect task/run state and artifact bytes from the isolated tracker.
    import asyncio

    from prefect.client.orchestration import get_client
    from prefect.client.schemas.filters import FlowRunFilter
    from prefect.settings import (
        PREFECT_API_AUTH_STRING,
        PREFECT_API_URL,
        PREFECT_SERVER_ALLOW_EPHEMERAL_MODE,
        temporary_settings,
    )

    async def inspect_runs():
        async with get_client() as client:
            runs = []
            for runid in [
                incident["prefect_flow_run_id"],
                recovered["prefect_flow_run_id"],
                reused["prefect_flow_run_id"],
                json.loads((rejected / ".batch-ops/status.json").read_text())[
                    "prefect_flow_run_id"
                ],
            ]:
                run = await client.read_flow_run(uuid.UUID(runid))
                tasks = await client.read_task_runs(
                    flow_run_filter=FlowRunFilter(id={"any_": [uuid.UUID(runid)]})
                )
                runs.append(
                    {
                        "id": runid,
                        "state": run.state.name,
                        "tasks": [
                            {"name": t.name, "state": t.state.name, "run_count": t.run_count}
                            for t in tasks
                        ],
                    }
                )
            return runs

    with temporary_settings(
        {
            PREFECT_API_URL: os.environ["PREFECT_API_URL"],
            PREFECT_API_AUTH_STRING: os.environ["PREFECT_API_AUTH_STRING"],
            PREFECT_SERVER_ALLOW_EPHEMERAL_MODE: False,
        }
    ):
        runs = asyncio.run(inspect_runs())
    require(
        [item["state"] for item in runs] == ["Failed", "Completed", "Completed", "Failed"],
        "Unexpected Prefect states",
    )
    os.environ["MLFLOW_TRACKING_URI"] = f"http://127.0.0.1:{ports[0]}"
    import mlflow
    from mlflow import MlflowClient

    imported = json.loads((output / "import.json").read_text())
    client = MlflowClient()
    run = client.get_run(imported["mlflow_run_id"])
    require(run.info.status == "FINISHED", "MLflow run did not finish")
    retrieved = Path(
        mlflow.artifacts.download_artifacts(
            run_id=run.info.run_id,
            artifact_path="model.pt",
            dst_path=str(state / "receipts/readback"),
        )
    )

    checkpoint_hash = digest(output / "model/model.pt")
    readback_hash = digest(retrieved)
    require(readback_hash == checkpoint_hash, "Downloaded checkpoint differs")
    events = [json.loads(line) for line in (ops / "events.jsonl").read_text().splitlines()]
    reused_count = sum(e["event"] == "stage_reused" for e in events)
    require(reused_count == 8, "Expected eight stage reuses")
    public = {
        "runner_source_sha256": digest(ROOT / "src/mlops_platform/batch.py"),
        "schema_version": 1,
        "scope": "actual saved-model batch operation; no new model fitting or production serving",
        "image": image,
        "scientific_source_commit": json.loads((output / "model/manifest.json").read_text())[
            "source"
        ]["git_commit"],
        "checkpoint_sha256": checkpoint_hash,
        "input_sha256": {n: digest(data / n) for n in cfg["input_files"]},
        "evaluation": json.loads((output / "evaluation.json").read_text()),
        "test_rows": len(actual),
        "sample_submission_id_order_verified": True,
        "prediction_sha256": digest(output / "submission.csv"),
        "first_failure": {
            "stage": incident["failed_stage"],
            "prediction_and_publication_blocked": True,
        },
        "recovery": {
            "same_configuration": True,
            "successful_evaluation_attempts": evaluation["attempt"],
            "dependency_total_attempts": attempts,
            "transient_retry_observed": True,
            "resolved_incident_retained": True,
        },
        "quality_rejection": {
            "threshold": check["max"],
            "observed": check["observed"],
            "prediction_and_publication_blocked": True,
        },
        "idempotent_reexecution": {
            "scientific_and_publication_stages_reused": True,
            "readiness_dependency_rechecked": True,
            "prediction_attempts": prediction["attempt"],
            "publication_attempts": publication["attempt"],
        },
        "prefect_runs": runs,
        "mlflow": {
            "run_id": run.info.run_id,
            "status": run.info.status,
            "artifact_readback_sha256": readback_hash,
        },
        "local_stage_events": {
            "count": len(events),
            "reused_count": reused_count,
        },
        "limitations": [
            "Research gate illustrates operational policy, not an independent accuracy claim.",
            "Application auth and isolated storage tested; no production endpoint, SLA, "
            "alert delivery, continuous retraining or backup restore claim.",
        ],
    }
finally:
    cleaning_up = True
    failure = sys.exception()
    cleanup_error = None
    if dependency_started:
        try:
            subprocess.run(["docker", "rm", "-f", dependency], check=True, capture_output=True)
        except Exception as error:
            cleanup_error = error
            print(f"Cleanup failed. Run docker rm -f {dependency}", file=sys.stderr)
    try:
        m.compose(state, "down", "--volumes", "--remove-orphans")
    except Exception as error:
        cleanup_error = cleanup_error or error
        print(f"Cleanup failed. Run docker compose -p {project} down --volumes", file=sys.stderr)
    cleaning_up = False
    if failure is None:
        if pending_exit is not None:
            raise pending_exit
        if cleanup_error is not None:
            raise cleanup_error

public["deployment"] = "unique disposable isolated Compose project; deleted after verification"
args.receipt.parent.mkdir(parents=True, exist_ok=True)
args.receipt.write_text(json.dumps(public, indent=2) + "\n")
for path in (output / "model", rejected / "model", state / "receipts/readback"):
    shutil.rmtree(path)
print(
    "Verified real saved-model batch, failures, bounded retry, resume, idempotence, "
    "ordered predictions and artifact readback"
)
