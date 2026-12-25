import importlib.util
import stat
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from mlops_platform.registry import ensure_experiment, validate_contract, validate_project_id

ROOT = Path(__file__).resolve().parents[1]


def load_script(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_client_owned_names_without_catalog_and_namespace_drift():
    from types import SimpleNamespace

    contract = {"experiment_name": "team/new-task", "artifact_namespace": "team/models/new-task"}
    validate_contract(contract)
    validate_project_id("previously-unknown-client")

    class Client:
        experiment = None
        calls = []

        def get_experiment_by_name(self, name):
            return self.experiment

        def create_experiment(self, name, *, artifact_location):
            self.calls.append((name, artifact_location))
            self.experiment = SimpleNamespace(
                experiment_id="17", artifact_location=artifact_location, lifecycle_stage="active"
            )
            return "17"

    client = Client()
    assert ensure_experiment(contract, client=client) == "17"
    assert ensure_experiment(contract, client=client) == "17"
    assert client.calls == [("team/new-task", "mlflow-artifacts:/team/models/new-task")]
    changed = {**contract, "artifact_namespace": "elsewhere"}
    with pytest.raises(ValueError, match="differs"):
        ensure_experiment(changed, client=client)
    assert len(client.calls) == 1
    for namespace in ["../escape", "a/../b", "/absolute", "s3://bucket/key", "a//b"]:
        with pytest.raises(ValueError, match="Invalid"):
            validate_contract({**contract, "artifact_namespace": namespace})
    with pytest.raises(ValueError, match="project ID"):
        validate_project_id("--privileged")


def test_runtime_secrets_are_owner_only_and_never_overwritten(tmp_path, monkeypatch):
    manage = load_script("platform_manage", ROOT / "scripts/manage.py")
    monkeypatch.setattr(manage, "ROOT", tmp_path)
    state = tmp_path / ".local" / "test"
    manage.initialize(state, "mlops-platform-smoke-test", 5551, 4251)
    contents = {}
    for secret in (state / "secrets").iterdir():
        assert stat.S_IMODE(secret.stat().st_mode) == 0o600
        contents[secret.name] = secret.read_text()
    assert (
        "MLOPS_NETWORK_NAME=mlops-platform-smoke-test_clients"
        in (state / "compose.env").read_text()
    )
    with pytest.raises(ValueError, match="already exists"):
        manage.initialize(state, "mlops-platform-smoke-test", 5551, 4251)
    assert {p.name: p.read_text() for p in (state / "secrets").iterdir()} == contents
    with pytest.raises(ValueError, match="namespace"):
        manage.initialize(tmp_path / ".local" / "bad", "predictive-research", 5551, 4251)
    with pytest.raises(ValueError, match="under"):
        manage.initialize(tmp_path / "outside", "mlops-platform-test", 5551, 4251)
    link = state / "link"
    link.symlink_to(state / "identity.json")
    with pytest.raises(ValueError, match="replace"):
        manage.secure_write(link, "bad")


def test_compose_network_storage_and_resource_boundaries():
    config = yaml.safe_load((ROOT / "compose.yaml").read_text())
    services = config["services"]
    assert not services["postgres"].get("ports")
    assert not services["seaweed"].get("ports")
    assert config["networks"]["backend"]["internal"] is True
    assert "MLOPS_NETWORK_NAME" in config["networks"]["clients"]["name"]
    for name in ["client", "worker"]:
        assert services[name]["networks"] == ["clients"]
        assert "seaweed_s3_config" not in services[name]["secrets"]
        assert "postgres_password" not in services[name]["secrets"]
    for service in services.values():
        assert "container_name" not in service
        assert all(port.startswith("127.0.0.1:") for port in service.get("ports", []))
        assert all("docker.sock" not in volume for volume in service.get("volumes", []))
        assert "latest" not in service["image"]
    core = [services[name] for name in ["postgres", "seaweed", "mlflow", "prefect"]]
    for group, cpus, memory in [(services.values(), 4.0, 5888), (core, 3.0, 4352)]:
        assert sum(float(service["cpus"]) for service in group) == cpus
        assert sum(int(service["mem_limit"].removesuffix("m")) for service in group) == memory
    assert all(not volume.get("external") for volume in config["volumes"].values())


def test_compose_wait_covers_health_chain():
    services = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]
    manage = load_script("platform_manage", ROOT / "scripts/manage.py")

    def startup(name):
        service = services[name]
        check = service.get("healthcheck", {})
        delay = int(check.get("start_period", "0s")[:-1])
        delay += int(check.get("interval", "0s")[:-1]) * check.get("retries", 0)
        return delay + max((startup(dep) for dep in service.get("depends_on", {})), default=0)

    assert max(map(startup, services)) <= manage.WAIT_SECONDS


def test_compose_swap():
    for service in yaml.safe_load((ROOT / "compose.yaml").read_text())["services"].values():
        assert service["memswap_limit"] == service["mem_limit"]


def test_compose_log_rotation():
    for service in yaml.safe_load((ROOT / "compose.yaml").read_text())["services"].values():
        assert service["logging"] == {
            "driver": "json-file",
            "options": {"max-size": "10m", "max-file": "3"},
        }


def test_compose_postgres_health():
    services = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]
    probe = " ".join(services["postgres"]["healthcheck"]["test"])
    for part in ["psql", "127.0.0.1", "pg_database", "mlflow", "prefect", "grep -qx 2"]:
        assert part in probe


@pytest.mark.parametrize("code, healthy", [("000", False), ("403", True), ("503", False)])
def test_compose_seaweed_health(code, healthy):
    services = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]
    test = services["seaweed"]["healthcheck"]["test"]
    command = test[1].replace("$$", "$") if test[0] == "CMD-SHELL" else " ".join(test[1:])
    result = subprocess.run(["sh", "-c", f"curl() {{ echo {code}; }}; {command}"])
    assert (result.returncode == 0) is healthy


def test_project_runner_uses_argument_vector_and_no_secret_values(tmp_path, monkeypatch):
    example = load_script("project_flow_example", ROOT / "examples/project_flow.py")
    data, output = tmp_path / "data", tmp_path / "output"
    data.mkdir()
    output.mkdir()
    monkeypatch.setenv("MLFLOW_TRACKING_PASSWORD", "test-secret-not-for-argv")
    command = ["python", "-m", "iceberg.cli", "train", "--run-dir", "/outputs/run with spaces"]
    image = "example/project@sha256:" + "a" * 64
    args = example.docker_command("iceberg", image, command, data, output, "approved-network", "id")
    assert args[-len(command) :] == command
    assert "MLFLOW_TRACKING_PASSWORD" in args
    assert "test-secret-not-for-argv" not in " ".join(args)
    assert any(part.endswith("dst=/data,readonly") for part in args)
    with pytest.raises(ValueError, match="digest"):
        example.docker_command("iceberg", "example:latest", command, data, output, "none", "id")
    local_image = "sha256:" + "b" * 64
    local = example.docker_command("iceberg", local_image, ["train"], data, output, "none", "id")
    assert local[-2:] == [local_image, "train"]
    with pytest.raises(ValueError, match="digest"):
        example.docker_command(
            "iceberg", "--privileged@sha256:" + "a" * 64, command, data, output, "none", "id"
        )


def test_project_network(tmp_path):
    example = load_script("project_flow_example", ROOT / "examples/project_flow.py")
    output = tmp_path / "output"
    output.mkdir()
    data = tmp_path / "data"
    data.mkdir()
    args = ("iceberg", "sha256:" + "a" * 64, ["train"], data, output)
    for network in ["none", "mlops-platform_clients", "kaggle-quant-collections_ui"]:
        command = example.docker_command(*args, network, "id")
        assert command[command.index("--network") + 1] == network
    for network in ["host", "container:x", None, "-bad", ""]:
        with pytest.raises(ValueError, match="network"):
            example.docker_command(*args, network, "id")


def test_mlflow_buffers_artifacts_on_disk():
    mlflow = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]["mlflow"]
    scratch = mlflow["environment"]["TMPDIR"]
    assert f"mlflow_scratch:{scratch}" in mlflow["volumes"]
    assert not any(entry.startswith(scratch) for entry in mlflow["tmpfs"])


def test_mlflow_scratch_is_emptied(tmp_path):
    spec = importlib.util.spec_from_file_location("entrypoint", ROOT / "docker/entrypoint.py")
    entrypoint = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(entrypoint)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep").write_text("x")
    scratch = tmp_path / "scratch"
    (scratch / "partial").mkdir(parents=True)
    (scratch / "partial/model.bin").write_text("x")
    (scratch / "link").symlink_to(outside)
    entrypoint.clear_scratch(scratch)
    assert not list(scratch.iterdir())
    assert (outside / "keep").exists()


def test_project_memory_swap(tmp_path):
    example = load_script("project_flow_example", ROOT / "examples/project_flow.py")
    data, output = tmp_path / "data", tmp_path / "output"
    data.mkdir()
    output.mkdir()
    args = example.docker_command(
        "iceberg", "sha256:" + "a" * 64, ["train"], data, output, "none", "id"
    )
    assert args[args.index("--memory-swap") + 1] == args[args.index("--memory") + 1]


def test_project_command_vector(tmp_path):
    example = load_script("project_flow_example", ROOT / "examples/project_flow.py")
    data, output = tmp_path / "data", tmp_path / "output"
    data.mkdir()
    output.mkdir()
    image = "sha256:" + "a" * 64
    with pytest.raises(ValueError, match="command"):
        example.docker_command("iceberg", image, "train", data, output, "none", "id")
    args = example.docker_command("iceberg", image, ["a b"], data, output, "none", "id")
    assert args[-1] == "a b"


@pytest.mark.parametrize(("data", "output"), [(".", "."), ("child", "."), (".", "child")])
def test_project_overlapping_mounts(tmp_path, data, output):
    example = load_script("project_flow_example", ROOT / "examples/project_flow.py")
    (tmp_path / "child").mkdir()
    with pytest.raises(ValueError, match="separate"):
        example.docker_command(
            "iceberg",
            "sha256:" + "a" * 64,
            ["train"],
            tmp_path / data,
            tmp_path / output,
            "none",
            "id",
        )


def test_project_timeout_cleanup(tmp_path, monkeypatch):
    example = load_script("project_flow_example", ROOT / "examples/project_flow.py")
    data, output = tmp_path / "data", tmp_path / "output"
    data.mkdir()
    output.mkdir()
    calls = []

    def run(args, **kwargs):
        calls.append((args, kwargs))
        if args[1] == "run":
            raise subprocess.TimeoutExpired(args, 7)

    monkeypatch.setattr(subprocess, "run", run)
    args = ("iceberg", "sha256:" + "a" * 64, ["train"], data, output, "none")
    with pytest.raises(subprocess.TimeoutExpired):
        example.run_container.fn(*args, timeout_seconds=7)
    command, options = calls[0]
    assert options["timeout"] == 7
    name = command[command.index("--name") + 1]
    assert name.startswith("mlops-project-")
    assert calls[1][0] == ["docker", "rm", "-f", name]
    for timeout in [0, 86401]:
        with pytest.raises(ValueError):
            example.run_container.fn(*args, timeout_seconds=timeout)
    assert len(calls) == 2


@pytest.mark.parametrize("option", [None, "--check-github", "--write"])
def test_portfolio_infrastructure_cli(option):
    args = [] if option is None else ["--kind", "infrastructure", option]
    result = subprocess.run(
        [sys.executable, ROOT / "scripts/check_portfolio.py", *args], capture_output=True, text=True
    )
    assert result.returncode == (0 if option is None else 2), result.stderr
    if option:
        assert "usage:" in result.stderr
