#!/usr/bin/env python3
"""Operate only explicitly named platform stacks; smoke stacks are disposable."""

import argparse
import fcntl
import hashlib
import json
import os
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import uuid
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WAIT_SECONDS = 360
START = ("up", "-d", "--build", "--wait", "--wait-timeout", str(WAIT_SECONDS))
QUERY_TIMEOUT = 30


def secure_write(path: Path, content: str) -> None:
    if path.exists() or path.is_symlink():
        raise ValueError(f"Refusing to replace existing state: {path.name}")
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as stream:
        stream.write(content)


def initialize(state: Path, project: str, mlflow_port: int, prefect_port: int) -> None:
    if not re.fullmatch(r"mlops-platform(?:-[a-z0-9-]+)?", project):
        raise ValueError("Compose project must be in the mlops-platform namespace")
    state = state.resolve()
    if not state.is_relative_to(ROOT / ".local"):
        raise ValueError("Platform state must live under this repository's .local directory")
    if state.exists():
        raise ValueError("State already exists; reuse it rather than rotating live credentials")
    if (
        not all(1024 <= port <= 65535 for port in [mlflow_port, prefect_port])
        or mlflow_port == prefect_port
    ):
        raise ValueError("Ports must be distinct unprivileged TCP ports")
    network = (
        project + "_clients"
        if project != "mlops-platform-development"
        else "mlops-platform_clients"
    )
    reject_duplicate_identity(state, project, network)
    state.mkdir(parents=True, mode=0o700)
    try:
        write_state(state, project, mlflow_port, prefect_port, network)
    except BaseException:
        shutil.rmtree(state)
        raise


def write_state(state: Path, project: str, mlflow_port: int, prefect_port: int, network: str):
    secret_dir = state / "secrets"
    secret_dir.mkdir(mode=0o700)
    (state / "receipts").mkdir(mode=0o700)
    for name in [
        "postgres_password",
        "mlflow_db_password",
        "prefect_db_password",
        "mlflow_password",
        "flask_secret",
    ]:
        secure_write(secret_dir / name, secrets.token_hex(32))
    secure_write(secret_dir / "prefect_auth_string", "platform:" + secrets.token_hex(32))
    storage = {
        "identities": [
            {
                "name": "mlflow",
                "credentials": [
                    {"accessKey": secrets.token_hex(16), "secretKey": secrets.token_hex(32)}
                ],
                "actions": [
                    "Read:mlops-artifacts",
                    "Write:mlops-artifacts",
                    "List:mlops-artifacts",
                    "Admin:mlops-artifacts",
                ],
            }
        ]
    }
    secure_write(secret_dir / "seaweed_s3_config.json", json.dumps(storage))
    secure_write(
        state / "compose.env",
        f"PLATFORM_SECRET_DIR={secret_dir}\n"
        f"PLATFORM_RECEIPT_DIR={state / 'receipts'}\n"
        f"MLFLOW_PORT={mlflow_port}\nPREFECT_PORT={prefect_port}\n"
        f"MLOPS_NETWORK_NAME={network}\n",
    )
    secure_write(
        state / "identity.json",
        json.dumps(
            {
                "project": project,
                "mlflow_port": mlflow_port,
                "prefect_port": prefect_port,
                "state_id": secrets.token_hex(32),
            }
        ),
    )


def reject_duplicate_identity(state: Path, project: str, network: str | None = None) -> None:
    base = ROOT / ".local"

    def walk_error(error):
        if not isinstance(error, FileNotFoundError) or Path(error.filename) != base:
            raise error

    for directory, dirs, files in base.walk(on_error=walk_error):
        if directory == base and "backups" in dirs:
            dirs.remove("backups")
        if directory == state.resolve() or "identity.json" not in files:
            continue
        path = directory / "identity.json"
        try:
            identity = json.loads(path.read_text())
        except OSError as error:
            raise ValueError(f"Cannot read {path}: {error}") from error
        except ValueError:
            continue
        if identity.get("project") == project:
            raise ValueError(
                f"Another state directory already owns this Compose project: {directory}"
            )
        if network and "compose.env" in files:
            lines = (directory / "compose.env").read_text().splitlines()
            if f"MLOPS_NETWORK_NAME={network}" in lines:
                raise ValueError(f"Client network {network} already used by {directory}")


def state_fingerprint(state: Path) -> str:
    identity = json.loads((state / "identity.json").read_text())
    if "state_id" in identity:
        if not isinstance(identity["state_id"], str) or not identity["state_id"].strip():
            raise ValueError("Invalid state ID")
        return identity["state_id"]
    return hashlib.sha256((state / "secrets/flask_secret").read_bytes()).hexdigest()


def discovered_resources(project: str) -> dict[str, set[str]]:
    resources = {}
    for kind, listing in [("container", ["ps", "--all"]), ("volume", ["volume", "ls"])]:
        result = subprocess.run(
            [
                "docker",
                *listing,
                "--filter",
                f"label=com.docker.compose.project={project}",
                "--format",
                "{{.ID}}" if kind == "container" else "{{.Name}}",
            ],
            check=True,
            timeout=QUERY_TIMEOUT,
            capture_output=True,
            text=True,
        )
        resources[kind] = set(result.stdout.splitlines())
    # Compose can reuse exact volume names even when project labels are absent/wrong.
    result = subprocess.run(
        ["docker", "volume", "ls", "--format", "{{.Name}}"],
        check=True,
        timeout=QUERY_TIMEOUT,
        capture_output=True,
        text=True,
    )
    resources["volume"].update(
        set(result.stdout.splitlines())
        & {project + name for name in ("_postgres_data", "_seaweed_data", "_mlflow_scratch")}
    )
    return resources


def verify_resource_ownership(state: Path) -> None:
    identity = validate_state(state)
    reject_duplicate_identity(state, identity["project"])
    expected = state_fingerprint(state)
    for kind, resources in discovered_resources(identity["project"]).items():
        for resource in resources:
            inspected = subprocess.run(
                [
                    "docker",
                    kind,
                    "inspect",
                    resource,
                    "--format",
                    "{{json .Config.Labels}}" if kind == "container" else "{{json .Labels}}",
                ],
                check=True,
                timeout=QUERY_TIMEOUT,
                capture_output=True,
                text=True,
            )
            labels = json.loads(inspected.stdout) or {}
            if labels.get("io.applied-ml.state") != expected:
                raise ValueError(
                    "Deployment resources belong to different or unlabelled state; "
                    "review adoption and restore the matching state before starting"
                )


def validate_state(state: Path) -> dict:
    """Read an existing deployment without rotating or repairing its credentials."""
    state = state.resolve()
    if not state.is_relative_to(ROOT / ".local"):
        raise ValueError("Invalid state location")
    if state.stat().st_mode & 0o077:
        raise ValueError("State directory must be private")

    def read_file(name):
        path = state / name
        if path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o077:
            raise ValueError(f"Missing or insecure state file: {name}")
        content = path.read_text()
        if not content.strip():
            raise ValueError(f"Empty state file: {name}")
        return content

    identity = json.loads(read_file("identity.json"))
    if not re.fullmatch(r"mlops-platform(?:-[a-z0-9-]+)?", identity["project"]):
        raise ValueError("Refusing to operate another Compose project")
    ports = [identity["mlflow_port"], identity["prefect_port"]]
    if (
        any(type(port) is not int or not 1024 <= port <= 65535 for port in ports)
        or ports[0] == ports[1]
    ):
        raise ValueError("Invalid stored service ports")
    secret_dir = state / "secrets"
    if secret_dir.is_symlink() or not secret_dir.is_dir() or secret_dir.stat().st_mode & 0o077:
        raise ValueError("Secret directory must be private and not a symlink")
    names = [
        "postgres_password",
        "mlflow_db_password",
        "prefect_db_password",
        "mlflow_password",
        "flask_secret",
        "prefect_auth_string",
        "seaweed_s3_config.json",
    ]
    for name in names:
        read_file("secrets/" + name)
    # Retain the network recorded by old deployments; new named stacks are scoped.
    lines = read_file("compose.env").splitlines()
    stored = dict(line.split("=", 1) for line in lines)
    network = stored.get("MLOPS_NETWORK_NAME")
    allowed_networks = {identity["project"] + "_clients"}
    if not identity["project"].startswith("mlops-platform-smoke-"):
        allowed_networks.add("mlops-platform_clients")
    if network not in allowed_networks:
        raise ValueError("Stored client network differs from deployment identity")
    stored_state = Path(stored.get("PLATFORM_SECRET_DIR", "")).parent
    expected = {
        "PLATFORM_SECRET_DIR": str(stored_state / "secrets"),
        "PLATFORM_RECEIPT_DIR": str(stored_state / "receipts"),
        "MLFLOW_PORT": str(ports[0]),
        "PREFECT_PORT": str(ports[1]),
        "MLOPS_NETWORK_NAME": network,
    }
    if not stored_state.is_absolute() or len(lines) != len(expected) or stored != expected:
        raise ValueError("Stored Compose configuration differs from deployment identity")
    if not (state / "receipts").is_dir() or (state / "receipts").is_symlink():
        raise ValueError("Missing or invalid receipt directory")
    return identity


@contextmanager
def project_lock(project: str):
    if not re.fullmatch(r"mlops-platform(?:-[a-z0-9-]+)?", project):
        raise ValueError("Compose project must be in the mlops-platform namespace")
    runtime = os.environ.get("XDG_RUNTIME_DIR")
    base = Path(runtime) if runtime else Path.home() / ".local/state"
    directory = base / "mlops-platform"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = directory.stat()
    if directory.is_symlink() or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("Project lock directory must be private")
    with (directory / f"{project}.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError(f"Another deployment of {project} is running") from None
        yield lock.fileno()


def compose(state: Path, *arguments, capture=False, pass_fds=(), timeout=None):
    state = state.resolve()
    if not state.is_relative_to(ROOT / ".local"):
        raise ValueError("Invalid state location")
    identity = validate_state(state)
    project = identity["project"]
    command = [
        "docker",
        "compose",
        "--project-name",
        project,
        "--env-file",
        str(state / "compose.env"),
        "--file",
        str(ROOT / "compose.yaml"),
        *arguments,
    ]
    # Shell variables must not override the selected state's paths, ports or network.
    environment = os.environ.copy()
    for key in [
        "MLFLOW_PORT",
        "PREFECT_PORT",
        "MLOPS_NETWORK_NAME",
        "COMPOSE_PROFILES",
    ]:
        environment.pop(key, None)
    environment["PLATFORM_SECRET_DIR"] = str(state / "secrets")
    environment["PLATFORM_RECEIPT_DIR"] = str(state / "receipts")
    environment["PLATFORM_STATE_FINGERPRINT"] = state_fingerprint(state)
    return subprocess.run(
        command,
        cwd=ROOT,
        env=environment,
        check=True,
        timeout=timeout,
        capture_output=capture,
        text=True,
        pass_fds=pass_fds,
    )


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def smoke() -> Path:
    def terminate(signum, frame):
        raise SystemExit(128 + signum)

    handlers = {}
    try:
        for sig in (signal.SIGTERM, signal.SIGHUP):
            handlers[sig] = signal.signal(sig, terminate)
        return run_smoke()
    finally:
        for sig, handler in handlers.items():
            signal.signal(sig, handler)


def run_smoke() -> Path:
    project = "mlops-platform-smoke-" + uuid.uuid4().hex[:12]
    state = ROOT / ".local" / project
    ports = [free_port(), free_port()]
    while ports[0] == ports[1]:
        ports[1] = free_port()
    initialize(state, project, *ports)
    failed = True
    try:
        main(["deploy", "--state", str(state)])
        compose(state, "run", "--rm", "client", "smoke")
        receipt = json.loads((state / "receipts" / "smoke.json").read_text())
        compose(
            state,
            "exec",
            "-T",
            "mlflow",
            "python",
            "docker/entrypoint.py",
            "storage-check",
            receipt["object_key"],
            receipt["artifact_sha256"],
        )
        # Recreate containers while retaining only this project's persistent volumes.
        compose(state, "down")
        main(["deploy", "--state", str(state)])
        compose(state, "run", "--rm", "client", "verify")
        compose(
            state,
            "exec",
            "-T",
            "mlflow",
            "python",
            "docker/entrypoint.py",
            "storage-check",
            receipt["object_key"],
            receipt["artifact_sha256"],
        )
        failed = False
    except Exception:
        try:
            result = compose(
                state, "logs", "--no-color", "--tail", "60", capture=True, timeout=QUERY_TIMEOUT
            )
            secure_write(state / "failure.log", result.stdout)
        except Exception as error:
            print(f"Cannot capture logs for {project}: {error}", file=sys.stderr)
        raise
    finally:
        # No shared project name, external volume, or general prune command is accepted.
        if not project.startswith("mlops-platform-smoke-"):
            raise RuntimeError("Refusing non-smoke volume removal")
        try:
            compose(state, "down", "--volumes", "--remove-orphans")
        except Exception as error:
            print(
                f"Cleanup failed for {project}: {error}\n"
                f"Run docker compose -p {project} down --volumes",
                file=sys.stderr,
            )
            if not failed:
                raise
    receipt_path = state / "receipts" / "smoke.json"
    print(f"Verified isolated integration; receipt: {receipt_path}")
    return receipt_path


def reject_existing_resources(project: str) -> None:
    """Never generate new passwords against orphaned stateful Docker resources."""
    if not re.fullmatch(r"mlops-platform(?:-[a-z0-9-]+)?", project):
        raise ValueError("Compose project must be in the mlops-platform namespace")
    if any(discovered_resources(project).values()):
        raise ValueError(
            f"Existing resources for {project}; restore its original state "
            "instead of generating credentials"
        )
    result = subprocess.run(
        [
            "docker",
            "network",
            "ls",
            "--filter",
            f"label=com.docker.compose.project={project}",
            "--format",
            "{{.Name}}",
        ],
        check=True,
        timeout=QUERY_TIMEOUT,
        capture_output=True,
        text=True,
    )
    if result.stdout.strip():
        raise ValueError("Existing deployment networks; restore the original state")


def deployment_summary(state: Path) -> None:
    identity = validate_state(state)
    print(f"Deployment: {identity['project']}")
    print(f"Checkout: {ROOT}")
    print(f"State: {state.resolve()}")
    print(f"MLflow: http://127.0.0.1:{identity['mlflow_port']}")
    print(f"Prefect: http://127.0.0.1:{identity['prefect_port']}")
    print(
        f"MLflow username: platform; password file: {state.resolve() / 'secrets/mlflow_password'}"
    )
    print(f"Prefect authentication file: {state.resolve() / 'secrets/prefect_auth_string'}")


def initialize_requested(args, project):
    reject_existing_resources(project)
    mlflow = args.mlflow_port if args.mlflow_port is not None else 5501
    prefect = args.prefect_port if args.prefect_port is not None else 4201
    for flag, port in [("--mlflow-port", mlflow), ("--prefect-port", prefect)]:
        if 1024 <= port <= 65535:
            with socket.socket() as listener:
                try:
                    listener.bind(("127.0.0.1", port))
                except OSError as error:
                    raise ValueError(f"Cannot bind {flag} {port}: {error}") from error
    initialize(args.state, project, mlflow, prefect)


def requested_identity(args):
    identity = validate_state(args.state)
    for key in ["project", "mlflow_port", "prefect_port"]:
        if getattr(args, key) is not None and getattr(args, key) != identity[key]:
            raise ValueError(
                f"Requested {key} differs from existing state; use its recorded identity"
            )
    return identity


def main(argv=None):
    # Dispatch without importing the platform SDKs into the lightweight host CLI.
    arguments = list(sys.argv[1:] if argv is None else argv)
    if arguments[:2] == ["model", "verify"]:
        import runpy

        controller = runpy.run_path(str(ROOT / "src/mlops_platform/serving.py"))
        controller["cli"](arguments[2:])
        return
    parser = argparse.ArgumentParser(
        prog="./infra", description="Operate this checkout's local Docker Compose deployment."
    )
    commands = parser.add_subparsers(dest="action", required=True)
    model_command = commands.add_parser(
        "model", help="Verify a client model through an HTTP canary"
    )
    model_actions = model_command.add_subparsers(dest="model_action", required=True)
    model_actions.add_parser("verify", help="Verify an exported model in its client Python runtime")
    descriptions = {
        "deploy": "Create or reuse protected state, validate and start services",
        "status": "Show services in the selected deployment",
        "logs": "Show service logs (may contain sensitive diagnostics)",
        "stop": "Stop the selected deployment, preserving its data volumes",
        "check": "Validate protected state and Compose configuration without starting services",
        "init": "Create new protected state without starting services (optional)",
        "verify": "Run and remove an isolated integration deployment",
    }
    aliases = {"stop": ["down"], "check": ["config"], "verify": ["smoke"]}
    for action, description in descriptions.items():
        command = commands.add_parser(
            action, help=description, description=description, aliases=aliases.get(action, [])
        )
        if action != "verify":
            command.add_argument("--state", type=Path, default=ROOT / ".local" / "development")
        if action in {"init", "deploy"}:
            command.add_argument(
                "--project", help="Compose identity for NEW state; existing identity must match"
            )
            command.add_argument(
                "--mlflow-port", type=int, help="MLflow port for NEW state (default: 5501)"
            )
            command.add_argument(
                "--prefect-port", type=int, help="Prefect port for NEW state (default: 4201)"
            )
        if action in {"deploy", "stop"}:
            command.add_argument("--worker", action="store_true", help="Include the Prefect worker")
        if action == "logs":
            command.add_argument(
                "service", nargs="?", choices=["postgres", "seaweed", "mlflow", "prefect", "worker"]
            )
            command.add_argument("--tail", type=int, default=100)
            command.add_argument("--follow", action="store_true")
    # Keep the old up action as a start-only compatibility path; it never initializes state.
    command = commands.add_parser(
        "up", help="Start existing state without initialization (compatibility)"
    )
    command.add_argument("--state", type=Path, default=ROOT / ".local" / "development")
    command.add_argument("--worker", action="store_true", help="Include the Prefect worker")
    args = parser.parse_args(argv)
    profile = ["--profile", "worker"] if getattr(args, "worker", False) else []
    if args.action in {"verify", "smoke"}:
        smoke()
        return
    if not args.state.is_absolute():
        args.state = ROOT / args.state
    if args.action == "init":
        project = args.project or "mlops-platform-development"
        with project_lock(project):
            initialize_requested(args, project)
        deployment_summary(args.state)
        return
    if args.action == "deploy":
        project = args.project or "mlops-platform-development"
        if args.state.exists() or args.state.is_symlink():
            project = requested_identity(args)["project"]
        subprocess.run(
            ["docker", "compose", "version"],
            check=True,
            timeout=QUERY_TIMEOUT,
            capture_output=True,
            text=True,
        )
        subprocess.run(
            ["docker", "info", "--format", "{{.ServerVersion}}"],
            check=True,
            timeout=QUERY_TIMEOUT,
            capture_output=True,
            text=True,
        )
        with project_lock(project) as fd:
            if not args.state.exists():
                initialize_requested(args, project)
            elif requested_identity(args)["project"] != project:
                raise ValueError("Stored project changed during deployment")
            verify_resource_ownership(args.state)
            compose(
                args.state, *profile, "config", "--quiet", pass_fds=(fd,), timeout=QUERY_TIMEOUT
            )
            compose(args.state, *profile, *START, pass_fds=(fd,))
        deployment_summary(args.state)
    elif args.action == "logs":
        if args.tail < 1:
            raise ValueError("Log tail must be positive")
        arguments = ["logs", "--tail", str(args.tail)]
        if args.follow:
            arguments.append("--follow")
        if args.service:
            arguments.append(args.service)
        compose(args.state, *arguments, timeout=None if args.follow else QUERY_TIMEOUT)
    else:
        actions = {
            "config": ["config", "--quiet"],
            "check": ["config", "--quiet"],
            "up": START,
            "down": ["down"],
            "stop": ["down"],
            "status": ["ps"],
        }
        if args.action in {"up", "stop", "down"}:
            with project_lock(validate_state(args.state)["project"]) as fd:
                verify_resource_ownership(args.state)
                compose(args.state, *profile, *actions[args.action], pass_fds=(fd,))
            return
        compose(args.state, *actions[args.action], timeout=QUERY_TIMEOUT)
        if args.action == "status":
            deployment_summary(args.state)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"Infrastructure operation failed: {error}", file=sys.stderr)
        raise SystemExit(1) from None
