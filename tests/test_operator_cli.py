"""Operator guarantees: deployment identity is independent of the calling shell."""

import hashlib
import importlib.util
import json
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def manager(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    spec = importlib.util.spec_from_file_location("operator_manage", ROOT / "scripts/manage.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "ROOT", tmp_path)
    return module


def snapshot(state):
    return {
        str(p.relative_to(state)): (p.read_bytes(), p.stat().st_mode)
        for p in state.rglob("*")
        if p.is_file()
    }


def test_repeated_deploy_preserves_credentials_and_selected_identity(manager, monkeypatch, capsys):
    state = manager.ROOT / ".local" / "development"
    manager.initialize(state, "mlops-platform-development", 5501, 4201)
    before = snapshot(state)
    calls = []

    def run(command, **kwargs):
        calls.append((command, kwargs))
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(manager.subprocess, "run", run)
    monkeypatch.setenv("PLATFORM_SECRET_DIR", "/unrelated/secrets")
    monkeypatch.setenv("MLOPS_NETWORK_NAME", "unrelated-network")
    monkeypatch.setenv("COMPOSE_PROFILES", "worker")
    for _ in range(2):
        manager.main(["deploy"])
    assert snapshot(state) == before
    compose_calls = [(argv, kw) for argv, kw in calls if "--project-name" in argv]
    assert len(compose_calls) == 4
    for argv, kw in compose_calls:
        assert argv[argv.index("--project-name") + 1] == "mlops-platform-development"
        assert argv[argv.index("--env-file") + 1] == str(state / "compose.env")
        assert kw["env"]["PLATFORM_SECRET_DIR"] == str(state / "secrets")
        assert kw["env"]["PLATFORM_RECEIPT_DIR"] == str(state / "receipts")
        assert all(key not in kw["env"] for key in ["MLOPS_NETWORK_NAME", "COMPOSE_PROFILES"])
    assert compose_calls[1][0][-6:] == ["up", "-d", "--build", "--wait", "--wait-timeout", "360"]
    output = capsys.readouterr().out
    assert "http://127.0.0.1:5501" in output
    assert (state / "secrets/mlflow_password").read_text() not in output


def test_partial_state_or_conflicting_identity_never_regenerates(manager, monkeypatch):
    state = manager.ROOT / ".local" / "development"
    manager.initialize(state, "mlops-platform-development", 5501, 4201)
    monkeypatch.setattr(
        manager.subprocess, "run", lambda *a, **k: pytest.fail("Docker must not run")
    )
    with pytest.raises(ValueError, match="differs"):
        manager.main(["deploy", "--mlflow-port", "9999"])
    secret = state / "secrets/mlflow_password"
    secret.unlink()
    before = snapshot(state)
    with pytest.raises(ValueError, match="state file"):
        manager.main(["deploy"])
    assert snapshot(state) == before
    assert not secret.exists()


def test_new_deployment_refuses_orphaned_volumes_before_generating_credentials(
    manager, monkeypatch
):
    def run(argv, **kwargs):
        return SimpleNamespace(
            stdout="orphaned_data" if argv[:3] == ["docker", "volume", "ls"] else ""
        )

    monkeypatch.setattr(manager.subprocess, "run", run)
    with pytest.raises(ValueError, match="restore its original state"):
        manager.main(["deploy"])
    assert not (manager.ROOT / ".local/development").exists()


def test_new_named_networks_isolated_and_legacy_state_reused(manager):
    for name in ["alpha", "beta"]:
        state = manager.ROOT / ".local" / name
        project = "mlops-platform-" + name
        manager.initialize(state, project, 5501, 4201)
        assert f"MLOPS_NETWORK_NAME={project}_clients" in (state / "compose.env").read_text()
        manager.validate_state(state)
    legacy = manager.ROOT / ".local/alpha/compose.env"
    legacy.write_text(
        legacy.read_text().replace("mlops-platform-alpha_clients", "mlops-platform_clients")
    )
    manager.validate_state(legacy.parent)


def test_stop_retains_volumes_and_logs_use_argument_vector(manager, monkeypatch):
    state = manager.ROOT / ".local/development"
    manager.initialize(state, "mlops-platform-development", 5501, 4201)
    calls = []

    def run(argv, **kwargs):
        calls.append(argv)
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(manager.subprocess, "run", run)
    manager.main(["stop"])
    assert calls[-1][-1] == "down"
    assert "--volumes" not in calls[-1]
    manager.main(["logs", "mlflow", "--tail", "25", "--follow"])
    assert calls[-1][-5:] == ["logs", "--tail", "25", "--follow", "mlflow"]


def test_launcher_help_runs_outside_checkout_without_python_packages(tmp_path):
    result = subprocess.run(
        [str(ROOT / "infra"), "--help"], cwd=tmp_path, capture_output=True, text=True, check=True
    )
    assert "deploy" in result.stdout
    assert "uv" not in result.stdout


def test_separately_prepared_state_cannot_rebind_same_project(manager):
    manager.initialize(manager.ROOT / ".local/a", "mlops-platform-example", 5501, 4201)
    with pytest.raises(ValueError, match="already owns"):
        manager.initialize(manager.ROOT / ".local/b", "mlops-platform-example", 5501, 4201)
    assert not (manager.ROOT / ".local/b").exists()


def test_existing_resources_require_matching_state_fingerprint(manager, monkeypatch):
    import json

    state = manager.ROOT / ".local/development"
    manager.initialize(state, "mlops-platform-development", 5501, 4201)
    labels = {}

    def run(argv, **kwargs):
        if argv[:3] == ["docker", "volume", "ls"]:
            return SimpleNamespace(stdout="persistent_data\n")
        if argv[:3] == ["docker", "volume", "inspect"]:
            return SimpleNamespace(stdout=json.dumps(labels))
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(manager.subprocess, "run", run)
    with pytest.raises(ValueError, match="unlabelled state"):
        manager.verify_resource_ownership(state)
    labels["io.applied-ml.state"] = manager.state_fingerprint(state)
    manager.verify_resource_ownership(state)
    labels["io.applied-ml.state"] = "another-state"
    with pytest.raises(ValueError, match="different or unlabelled"):
        manager.verify_resource_ownership(state)


def test_foreign_state_cannot_stop_another_deployment(manager, monkeypatch):
    import json

    state = manager.ROOT / ".local/development"
    manager.initialize(state, "mlops-platform-development", 5501, 4201)
    calls = []

    def run(argv, **kwargs):
        calls.append(argv)
        if argv[:3] == ["docker", "ps", "--all"]:
            return SimpleNamespace(stdout="another-container\n")
        if argv[:3] == ["docker", "container", "inspect"]:
            return SimpleNamespace(stdout=json.dumps({"io.applied-ml.state": "foreign-state"}))
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(manager.subprocess, "run", run)
    with pytest.raises(ValueError, match="different or unlabelled"):
        manager.main(["stop"])
    assert not any("down" in argv for argv in calls)


def test_exact_unlabelled_volume_name_cannot_be_reused(manager, monkeypatch):
    state = manager.ROOT / ".local/development"
    manager.initialize(state, "mlops-platform-development", 5501, 4201)

    def run(argv, **kwargs):
        if argv == ["docker", "volume", "ls", "--format", "{{.Name}}"]:
            return SimpleNamespace(stdout="mlops-platform-development_postgres_data\n")
        if argv[:3] == ["docker", "volume", "inspect"]:
            return SimpleNamespace(stdout="{}")
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(manager.subprocess, "run", run)
    with pytest.raises(ValueError, match="unlabelled state"):
        manager.verify_resource_ownership(state)
    with pytest.raises(ValueError, match="restore its original state"):
        manager.reject_existing_resources("mlops-platform-development")


def test_flask_rotation_preserves_resource_ownership(manager, monkeypatch):
    state = manager.ROOT / ".local/development"
    manager.initialize(state, "mlops-platform-development", 5501, 4201)
    fingerprint = manager.state_fingerprint(state)

    def run(argv, **kwargs):
        if "inspect" in argv:
            return SimpleNamespace(stdout=json.dumps({"io.applied-ml.state": fingerprint}))
        return SimpleNamespace(stdout="persistent_data\n")

    monkeypatch.setattr(manager.subprocess, "run", run)
    manager.verify_resource_ownership(state)
    (state / "secrets/flask_secret").write_text("replacement")
    assert manager.state_fingerprint(state) == fingerprint
    manager.verify_resource_ownership(state)


def test_legacy_state_uses_flask_hash(manager):
    state = manager.ROOT / ".local/development"
    manager.initialize(state, "mlops-platform-development", 5501, 4201)
    path = state / "identity.json"
    identity = json.loads(path.read_text())
    identity.pop("state_id", None)
    path.write_text(json.dumps(identity))
    expected = hashlib.sha256((state / "secrets/flask_secret").read_bytes()).hexdigest()
    assert manager.state_fingerprint(state) == expected


def test_moved_checkout_uses_current_mounts(manager, monkeypatch):
    manager.ROOT = manager.ROOT / "old"
    state = manager.ROOT / ".local/development"
    manager.initialize(state, "mlops-platform-development", 5501, 4201)
    before = snapshot(state)
    manager.ROOT = manager.ROOT.rename(manager.ROOT.with_name("new"))
    state = manager.ROOT / ".local/development"
    calls = []

    def run(argv, **kwargs):
        if "--project-name" in argv:
            calls.append(argv[argv.index("--file") + 2])
            assert kwargs["env"]["PLATFORM_SECRET_DIR"] == str(state / "secrets")
            assert kwargs["env"]["PLATFORM_RECEIPT_DIR"] == str(state / "receipts")
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(manager.subprocess, "run", run)
    manager.main(["deploy"])
    manager.main(["stop"])
    assert calls == ["config", "up", "down"]
    assert snapshot(state) == before


def test_mismatched_mount_parents_rejected(manager):
    state = manager.ROOT / ".local/development"
    manager.initialize(state, "mlops-platform-development", 5501, 4201)
    path = state / "compose.env"
    path.write_text(path.read_text().replace("/receipts", "/other/receipts"))
    with pytest.raises(ValueError, match="Stored Compose configuration"):
        manager.validate_state(state)


@pytest.mark.parametrize("runtime_dir", [True, False])
def test_two_checkouts_cannot_deploy_same_project(manager, monkeypatch, runtime_dir):
    if not runtime_dir:
        monkeypatch.delenv("XDG_RUNTIME_DIR")
        monkeypatch.setenv("HOME", str(manager.ROOT))
    spec = importlib.util.spec_from_file_location("other_manage", ROOT / "scripts/manage.py")
    other = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(other)
    other.ROOT = manager.ROOT / "other"
    manager.ROOT = manager.ROOT / "first"
    containers = {}
    volumes = {}
    starts = []
    child_fds = []

    def run(argv, **kwargs):
        if "up" in argv:
            starts.append(kwargs["cwd"])
            if kwargs["cwd"] == manager.ROOT:
                with pytest.raises(ValueError, match="Another deployment.*running"):
                    other.main(["deploy"])
                assert not (other.ROOT / ".local/development").exists()
                for action in ["up", "stop"]:
                    with pytest.raises(ValueError, match="Another deployment.*running"):
                        manager.main([action])
                child_fds.append(os.dup(kwargs["pass_fds"][0]))
            owner = kwargs["env"]["PLATFORM_STATE_FINGERPRINT"]
            volumes.setdefault("postgres_data", owner)
            containers["postgres"] = owner
        if argv[1] == "ps":
            return SimpleNamespace(stdout="\n".join(containers))
        if argv[1:3] == ["volume", "ls"]:
            return SimpleNamespace(stdout="\n".join(volumes))
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(manager.subprocess, "run", run)
    manager.main(["deploy"])
    try:
        with pytest.raises(ValueError, match="Another deployment.*running"):
            other.main(["deploy"])
    finally:
        os.close(child_fds.pop())
    with pytest.raises(ValueError, match="restore its original state"):
        other.main(["deploy"])
    assert starts == [manager.ROOT]
    assert volumes["postgres_data"] == containers["postgres"]


def test_null_state_id_cannot_claim_unlabelled_volume(manager, monkeypatch):
    state = manager.ROOT / ".local/development"
    manager.initialize(state, "mlops-platform-development", 5501, 4201)
    path = state / "identity.json"
    identity = json.loads(path.read_text())
    identity["state_id"] = None
    path.write_text(json.dumps(identity))

    def run(argv, **kwargs):
        return SimpleNamespace(stdout="{}" if "inspect" in argv else "persistent_data\n")

    monkeypatch.setattr(manager.subprocess, "run", run)
    with pytest.raises(ValueError, match="Invalid state ID"):
        manager.verify_resource_ownership(state)


@pytest.fixture
def docker_calls(manager, monkeypatch):
    calls = []

    def run(argv, **kwargs):
        calls.append((argv, kwargs))
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(manager.subprocess, "run", run)
    return calls


@pytest.mark.parametrize("action", ["deploy", "up", "stop"])
def test_worker_profile(manager, docker_calls, action):
    state = manager.ROOT / ".local/development"
    manager.initialize(state, "mlops-platform-development", 5501, 4201)
    manager.main([action])
    assert "--profile" not in docker_calls[-1][0]
    manager.main([action, "--worker"])
    argv, options = docker_calls[-1]
    index = argv.index("--profile")
    assert argv[index : index + 3] == ["--profile", "worker", "down" if action == "stop" else "up"]
    assert options["env"]["PLATFORM_STATE_FINGERPRINT"] == manager.state_fingerprint(state)


def test_network_collision(manager):
    base = manager.ROOT / ".local"
    manager.initialize(base / "development", "mlops-platform-development", 5501, 4201)
    with pytest.raises(ValueError, match="network"):
        manager.initialize(base / "second", "mlops-platform", 5502, 4202)
    assert not (base / "second").exists()
    manager.initialize(base / "second", "mlops-platform-alpha", 5502, 4202)


def test_backup_and_duplicate(manager, docker_calls):
    import shutil

    base = manager.ROOT / ".local"
    state = base / "development"
    manager.initialize(state, "mlops-platform-development", 5501, 4201)
    shutil.copytree(state, base / "backups/x")
    manager.main(["stop"])
    assert docker_calls[-1][0][-1] == "down"
    shutil.copytree(state, base / "other/x")
    with pytest.raises(ValueError, match="other/x"):
        manager.main(["stop"])


def test_init_during_init(manager, monkeypatch, docker_calls):
    from unittest.mock import MagicMock

    monkeypatch.setattr(manager.socket, "socket", MagicMock())
    write = manager.secure_write

    def interleave(path, content):
        if path.name == "identity.json" and path.parent.name == "a":
            with pytest.raises(ValueError, match="running"):
                manager.main(["init", "--state", ".local/b"])
        write(path, content)

    monkeypatch.setattr(manager, "secure_write", interleave)
    manager.main(["init", "--state", ".local/a"])
    assert not (manager.ROOT / ".local/b").exists()


@pytest.mark.parametrize("action, flag", [("deploy", "--mlflow-port"), ("init", "--prefect-port")])
def test_busy_port(manager, docker_calls, action, flag):
    with manager.socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        with pytest.raises(ValueError, match=flag):
            manager.main([action, flag, str(listener.getsockname()[1])])
    assert not (manager.ROOT / ".local/development").exists()


def test_interrupted_init(manager, monkeypatch):
    state = manager.ROOT / ".local/development"
    write = manager.secure_write
    count = 0

    def interrupt(path, content):
        nonlocal count
        count += 1
        if count == 4:
            raise KeyboardInterrupt
        write(path, content)

    monkeypatch.setattr(manager, "secure_write", interrupt)
    with pytest.raises(KeyboardInterrupt):
        manager.initialize(state, "mlops-platform-development", 5501, 4201)
    assert not state.exists()


@pytest.mark.parametrize("empty", [True, False])
def test_missing_identity(manager, empty):
    state = manager.ROOT / ".local/development"
    if empty:
        state.mkdir(mode=0o700, parents=True)
    else:
        manager.initialize(state, "mlops-platform-development", 5501, 4201)
        (state / "identity.json").unlink()
    with pytest.raises(ValueError, match="Missing or insecure state file: identity.json"):
        manager.main(["deploy"])


def test_preflight_port_change(manager, monkeypatch):
    def run(argv, **kwargs):
        assert "up" not in argv
        if argv[1] == "info":
            manager.initialize(
                manager.ROOT / ".local/development", "mlops-platform-development", 5502, 4201
            )
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(manager.subprocess, "run", run)
    with pytest.raises(ValueError, match="differs"):
        manager.main(["deploy", "--mlflow-port", "5501"])


def test_unreadable_peer(manager, monkeypatch):
    base = manager.ROOT / ".local"
    manager.initialize(base / "a", "mlops-platform-example", 5501, 4201)
    read = Path.read_text

    def unreadable(path):
        if path == base / "a/identity.json":
            raise OSError("unreadable")
        return read(path)

    monkeypatch.setattr(Path, "read_text", unreadable)
    with pytest.raises((ValueError, OSError), match="a/identity.json"):
        manager.initialize(base / "b", "mlops-platform-example", 5501, 4201)
    assert not (base / "b").exists()


def test_query_timeouts(manager, docker_calls):
    manager.initialize(
        manager.ROOT / ".local/development", "mlops-platform-development", 5501, 4201
    )
    manager.main(["up"])
    assert docker_calls[-1][0][-3:] == ["--wait", "--wait-timeout", "360"]
    manager.main(["deploy"])
    manager.main(["logs", "--follow"])
    for argv, options in docker_calls:
        if "--build" in argv or "--follow" in argv:
            assert options.get("timeout") is None
        else:
            assert options["timeout"] == 30


def test_timeout_error(monkeypatch, capsys):
    import runpy
    import sys

    def timeout(argv, **kwargs):
        raise subprocess.TimeoutExpired(argv, 30)

    monkeypatch.setattr(subprocess, "run", timeout)
    monkeypatch.setattr(sys, "argv", ["infra", "deploy", "--state", "tests/nonexistent"])
    with pytest.raises(SystemExit) as error:
        runpy.run_path(str(ROOT / "scripts/manage.py"), run_name="__main__")
    assert error.value.code == 1
    message = capsys.readouterr().err
    assert "timed out" in message and len(message.splitlines()) == 1


@pytest.mark.parametrize("fault", ["deploy", "logs", "missing", "down", "SIGTERM", "SIGHUP"])
def test_smoke_teardown(manager, monkeypatch, capsys, fault):
    import signal

    monkeypatch.setattr(manager, "free_port", iter([5501, 4201]).__next__)
    calls = []

    def run(argv, **kwargs):
        if "up" in argv:
            if fault == "missing":
                Path(argv[argv.index("--env-file") + 1]).unlink()
            if fault.startswith("SIG"):
                signal.raise_signal(getattr(signal, fault))
            raise RuntimeError("deploy failed")
        if "logs" in argv and fault == "logs":
            raise subprocess.TimeoutExpired(argv, 30)
        if "down" in argv:
            calls.append(argv)
            if fault == "down":
                raise RuntimeError("down failed")
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(manager.subprocess, "run", run)
    if fault.startswith("SIG"):
        sig = getattr(signal, fault)
        previous = signal.signal(sig, signal.SIG_IGN)
        try:
            with pytest.raises(SystemExit):
                manager.smoke()
            assert signal.getsignal(sig) == signal.SIG_IGN
        finally:
            signal.signal(sig, previous)
    else:
        with pytest.raises(RuntimeError, match="deploy failed"):
            manager.smoke()
    (state,) = (manager.ROOT / ".local").iterdir()
    if fault in {"missing", "down"}:
        assert f"docker compose -p {state.name} down --volumes" in capsys.readouterr().err
    if fault != "missing":
        (argv,) = calls
        assert argv[argv.index("--project-name") + 1] == state.name
        assert argv[-3:] == ["down", "--volumes", "--remove-orphans"]


@pytest.mark.parametrize("status", [503, 403, "permanent", "timeouts"])
def test_bucket_startup(monkeypatch, status):
    from unittest.mock import Mock

    from botocore.exceptions import ClientError, ConnectTimeoutError, ReadTimeoutError

    spec = importlib.util.spec_from_file_location("entrypoint", ROOT / "docker/entrypoint.py")
    entry = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(entry)
    client = Mock()
    monkeypatch.setattr(
        entry,
        "time",
        SimpleNamespace(sleep=lambda seconds: None, monotonic=iter(range(0, 1000, 10)).__next__),
    )

    def error(code):
        return ClientError({"ResponseMetadata": {"HTTPStatusCode": code}}, "HeadBucket")

    if status == 403:
        client.head_bucket.side_effect = error(403)
        with pytest.raises(ClientError):
            entry.ensure_bucket(client)
        assert client.head_bucket.call_count == 1
    elif status == "permanent":
        client.head_bucket.side_effect = error(503)
        with pytest.raises(RuntimeError, match="SeaweedFS is unavailable"):
            entry.ensure_bucket(client)
        assert 1 < client.head_bucket.call_count <= 6
    else:
        failures = (
            [error(503), error(503)]
            if status == 503
            else [ConnectTimeoutError(endpoint_url="s3"), ReadTimeoutError(endpoint_url="s3")]
        )
        client.head_bucket.side_effect = [*failures, error(404)]
        entry.ensure_bucket(client)
        client.create_bucket.assert_called_once_with(Bucket="mlops-artifacts")


@pytest.mark.parametrize("action, flag", [("deploy", "--mlflow-port"), ("init", "--prefect-port")])
def test_port_retry(manager, docker_calls, monkeypatch, action, flag):
    from unittest.mock import MagicMock

    listener = MagicMock()
    monkeypatch.setattr(manager.socket, "socket", lambda: listener)

    def bind(address):
        if address == ("127.0.0.1", 5555):
            raise OSError("Address already in use")

    listener.__enter__.return_value.bind.side_effect = bind
    with pytest.raises(ValueError, match=flag):
        manager.main([action, flag, "5555"])
    assert not (manager.ROOT / ".local/development").exists()
    manager.main([action, flag, "5556"])
    assert (manager.ROOT / ".local/development/identity.json").exists()
