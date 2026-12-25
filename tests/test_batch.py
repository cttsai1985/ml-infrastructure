import copy
import json
import subprocess

import pytest

from mlops_platform import batch


def config():
    return {
        "schema_version": 1,
        "project_id": "iceberg",
        "owner": "repository maintainer",
        "image": "sha256:" + "a" * 64,
        "input_files": ["train.json"],
        "stages": [
            {"name": "fit", "command": ["train"], "outputs": ["model.json"]},
            {
                "name": "gate",
                "kind": "gate",
                "checks": [{"path": "model.json", "metric": "loss", "max": 0.3}],
            },
            {"name": "publish", "command": ["track"], "publishes_candidate": True},
        ],
    }


def test_training_retry_and_ungated_publication_are_rejected():
    cfg = config()
    batch.validate_config(cfg)
    cfg["stages"][0]["retries"] = 1
    with pytest.raises(ValueError, match="read-only"):
        batch.validate_config(cfg)
    cfg = config()
    cfg["stages"] = [cfg["stages"][-1], *cfg["stages"][:-1]]
    with pytest.raises(ValueError, match="earlier quality gate"):
        batch.validate_config(cfg)


def test_resume_reuses_fit_but_rejects_tampered_model(tmp_path, monkeypatch):
    data = tmp_path / "data"
    output = tmp_path / "out"
    state = output / ".batch-ops"
    data.mkdir()
    state.mkdir(parents=True)
    cfg = config()
    calls = []

    def fake_container(*arguments):
        calls.append(arguments[0]["name"])
        (output / "model.json").write_text('{"loss": 0.2}')
        return {}

    monkeypatch.setattr(batch, "container", fake_container)
    first = batch.run_stage.fn(cfg["stages"][0], cfg, data, output, state, "flow1")
    second = batch.run_stage.fn(cfg["stages"][0], cfg, data, output, state, "flow2")
    assert first == second
    assert calls == ["fit"]
    (output / "model.json").write_text('{"loss": 0.1}')
    with pytest.raises(ValueError, match="changed"):
        batch.run_stage.fn(cfg["stages"][0], cfg, data, output, state, "flow3")


def test_failed_gate_records_observed_value_and_blocks_publication(tmp_path, monkeypatch):
    cfg = config()
    output = tmp_path / "out"
    state = output / ".batch-ops"
    state.mkdir(parents=True)
    (output / "model.json").write_text('{"loss": 0.5}')
    cfg["stages"] = cfg["stages"][1:]
    calls = []
    real = batch.run_stage.fn

    class LocalTask:
        def with_options(self, **kwargs):
            def invoke(*arguments):
                calls.append(arguments[0]["name"])
                return real(*arguments)

            return invoke

    monkeypatch.setattr(batch, "run_stage", LocalTask())
    with pytest.raises(batch.GateRejected):
        batch.batch_flow.fn(cfg, tmp_path, output)
    assert calls == ["gate"]
    receipt = json.loads((state / "gate.json").read_text())
    assert receipt["checks"][0]["observed"] == 0.5
    incident = json.loads((state / "incident.json").read_text())
    assert incident["failed_stage"] == "gate"
    assert incident["owner"] == cfg["owner"]


def test_quality_gate_resume_rechecks_metric_fingerprint(tmp_path):
    state = tmp_path / ".batch-ops"
    state.mkdir()
    (tmp_path / "model.json").write_text('{"loss": 0.2}')
    cfg = config()
    stage = cfg["stages"][1]
    batch.run_stage.fn(stage, cfg, tmp_path, tmp_path, state, "first")
    (tmp_path / "model.json").write_text('{"loss": 0.9}')
    with pytest.raises(ValueError, match="changed"):
        batch.run_stage.fn(stage, cfg, tmp_path, tmp_path, state, "second")


def test_resume_refuses_changed_data_or_image(tmp_path, monkeypatch):
    monkeypatch.setenv("PREFECT_API_URL", "http://approved.invalid/api")
    data = tmp_path / "data"
    output = tmp_path / "output"
    data.mkdir()
    (data / "train.json").write_text("original")

    class LocalFlow:
        def with_options(self, **kwargs):
            def invoke(*args):
                from prefect.settings import get_current_settings

                settings = get_current_settings()
                assert settings.api.url == "http://approved.invalid/api"
                assert batch.PREFECT_SERVER_ALLOW_EPHEMERAL_MODE.value() is False
                return {"status": "completed"}

            return invoke

    monkeypatch.setattr(batch, "batch_flow", LocalFlow())
    batch.execute(config(), data, output)
    changed = copy.deepcopy(config())
    changed["image"] = "sha256:" + "b" * 64
    with pytest.raises(ValueError, match="identity changed"):
        batch.execute(changed, data, output)
    (data / "train.json").write_text("different")
    with pytest.raises(ValueError, match="identity changed"):
        batch.execute(config(), data, output)


def test_deadline_always_removes_exact_container_and_keeps_private_log(tmp_path, monkeypatch):
    calls = []

    def timed_out(arguments, **kwargs):
        calls.append(arguments)
        if arguments[1] == "run":
            raise subprocess.TimeoutExpired(arguments, 1)
        return subprocess.CompletedProcess(arguments, 0)

    monkeypatch.setattr(batch.subprocess, "run", timed_out)
    stage = {"name": "timeout", "command": ["train"], "timeout_seconds": 1}
    with pytest.raises(subprocess.TimeoutExpired):
        batch.container(stage, config(), tmp_path, tmp_path, tmp_path, 1, "flow")
    name = calls[0][calls[0].index("--name") + 1]
    assert calls[1] == ["docker", "rm", "-f", name]
    assert (tmp_path / "timeout-attempt-1.log").stat().st_mode & 0o777 == 0o600


def test_gate_rejects_nonfinite_and_path_escape(tmp_path):
    (tmp_path / "metric.json").write_text('{"loss": NaN}')
    with pytest.raises(batch.GateRejected):
        batch.gate(tmp_path, [{"path": "metric.json", "metric": "loss", "max": 0.3}])
    with pytest.raises(ValueError, match="escapes"):
        batch.fingerprints(tmp_path, ["../outside"])


def test_live_readiness_without_artifacts_is_not_permanently_cached(tmp_path, monkeypatch):
    state = tmp_path / ".batch-ops"
    state.mkdir()
    calls = []
    monkeypatch.setattr(batch, "container", lambda *args: calls.append(1) or {})
    cfg = config()
    stage = {"name": "readiness", "command": ["check"], "read_only": True}
    batch.run_stage.fn(stage, cfg, tmp_path, tmp_path, state, "first")
    batch.run_stage.fn(stage, cfg, tmp_path, tmp_path, state, "second")
    assert len(calls) == 2


@pytest.fixture
def local_batch(tmp_path, monkeypatch):
    monkeypatch.setenv("PREFECT_API_URL", "http://approved.invalid/api")
    monkeypatch.setattr(batch.batch_flow, "with_options", lambda **kwargs: batch.batch_flow.fn)
    monkeypatch.setattr(batch.run_stage, "with_options", lambda **kwargs: batch.run_stage.fn)
    data, output = tmp_path / "data", tmp_path / "output"
    data.mkdir()
    (data / "train.json").write_text("original")
    output.mkdir()
    (output / "model.json").write_text('{"loss": 0.2}')
    cfg = config()
    cfg["stages"][0] = {"name": "ready", "command": ["check"], "read_only": True}
    cfg["stages"].append({"name": "deliver", "command": ["deliver"]})
    return cfg, data, output


@pytest.mark.parametrize("status", ["running", "failed"])
def test_later_container_blocks_resume(local_batch, monkeypatch, status):
    cfg, data, output = local_batch
    state = output / ".batch-ops"
    state.mkdir()
    path = state / "deliver.json"
    batch.write_json(path, {"status": status, "attempt": 1, "container": "old-writer"})
    calls = []

    def docker(args, **kwargs):
        calls.append(args)
        if args[1] == "ps":
            return listing
        if args[-1] == "deliver":
            receipt = json.loads(path.read_text())
            assert receipt["status"] == "running"
            assert receipt["container"] == args[args.index("--name") + 1]
        return subprocess.CompletedProcess(args, 0)

    monkeypatch.setattr(batch.subprocess, "run", docker)
    for code, stdout in [(0, b"id"), (1, b"")]:
        listing = subprocess.CompletedProcess([], code, stdout)
        with pytest.raises(RuntimeError, match="old-writer"):
            batch.execute(cfg, data, output)
        assert calls == [["docker", "ps", "-aq", "--filter", "name=^old-writer$"]]
        calls.clear()
    listing = subprocess.CompletedProcess([], 0, b"")
    batch.execute(cfg, data, output)
    assert json.loads(path.read_text())["attempt"] == 2


@pytest.mark.parametrize("deadline", [True, False])
def test_cleanup_preserves_stage_result(local_batch, monkeypatch, deadline):
    cfg, data, output = local_batch
    state = output / ".batch-ops"
    stage = cfg["stages"][0]
    state.mkdir()
    timeout = subprocess.TimeoutExpired("train", 1)

    def docker(args, **kwargs):
        if args[1] == "run" and deadline:
            raise timeout
        if args[1] == "rm" and not deadline:
            raise subprocess.TimeoutExpired(args, 30)
        return subprocess.CompletedProcess(args, int(args[1] == "rm"), b"id")

    monkeypatch.setattr(batch.subprocess, "run", docker)
    if deadline:
        with pytest.raises(subprocess.TimeoutExpired) as error:
            batch.run_stage.fn(stage, cfg, data, output, state, "flow")
        assert error.value is timeout
    else:
        batch.run_stage.fn(stage, cfg, data, output, state, "flow")
    receipt = json.loads((state / "ready.json").read_text())
    assert receipt["status"] == ("failed" if deadline else "completed")
    events = [json.loads(line) for line in (state / "events.jsonl").read_text().splitlines()]
    assert any(
        e["event"] == "container_cleanup_failed" and e["container"] == receipt["container"]
        for e in events
    )
    with pytest.raises(RuntimeError, match=receipt["container"]):
        batch.execute(cfg, data, output)


@pytest.mark.parametrize("name", ["manifest", "status", "incident"])
def test_reserved_stage_names(name):
    cfg = config()
    cfg["stages"][0]["name"] = name
    with pytest.raises(ValueError, match="reserved"):
        batch.validate_config(cfg)


@pytest.mark.parametrize("lost_receipt", [False, True])
def test_unknown_publication_requires_confirmation(local_batch, monkeypatch, lost_receipt):
    cfg, data, output = local_batch
    runs = []
    publications = []
    write = batch.write_json

    def write_receipt(path, receipt):
        if lost_receipt and path.name == "publish.json" and receipt["status"] == "completed":
            raise OSError("receipt lost")
        write(path, receipt)

    def docker(args, **kwargs):
        if args[1] == "run":
            runs.append(args[-1])
            if args[-1] == "track":
                publications.append(args)
                if len(publications) == 1 and not lost_receipt:
                    raise subprocess.TimeoutExpired(args, 1)
        return subprocess.CompletedProcess(args, 0, b"")

    monkeypatch.setattr(batch.subprocess, "run", docker)
    monkeypatch.setattr(batch, "write_json", write_receipt)
    with pytest.raises(OSError if lost_receipt else subprocess.TimeoutExpired):
        batch.execute(cfg, data, output)
    monkeypatch.setattr(batch, "write_json", write)
    with pytest.raises(ValueError, match="tracker"):
        batch.execute(cfg, data, output)
    with pytest.raises(ValueError, match="tracker"):
        batch.execute(cfg, data, output, confirm_republish=["deliver"])
    assert runs == ["check", "track"]
    batch.execute(cfg, data, output, confirm_republish=["publish"])
    assert len(publications) == 2
    other = output.parent / "other"
    other.mkdir()
    (other / "model.json").write_text('{"loss": 0.2}')
    batch.execute(cfg, data, other)
    first, retry, new = [
        next(arg for arg in args if arg.startswith("MLOPS_PUBLICATION_KEY="))
        for args in publications
    ]
    assert first == retry
    assert new != first


@pytest.mark.parametrize("read_only", [True, False])
def test_container_masks_state(tmp_path, monkeypatch, read_only):
    calls = []

    def docker(args, **kwargs):
        calls.append(args)
        return subprocess.CompletedProcess(args, 0)

    monkeypatch.setattr(batch.subprocess, "run", docker)
    stage = {**config()["stages"][0], "read_only": read_only}
    batch.container(stage, config(), tmp_path, tmp_path, tmp_path, 1, "flow")
    args = calls[0]
    bind = f"type=bind,src={tmp_path},dst=/outputs" + (",readonly" if read_only else "")
    index = args.index(bind)
    assert args[index + 1 : index + 3] == ["--mount", "type=tmpfs,dst=/outputs/.batch-ops"]


@pytest.mark.parametrize(
    "path", [".batch-ops", ".batch-ops/x", "./.batch-ops/x", "a/../.batch-ops/x"]
)
@pytest.mark.parametrize("gate", [True, False])
def test_state_artifacts_rejected(path, gate):
    cfg = config()
    if gate:
        cfg["stages"][1]["checks"][0]["path"] = path
    else:
        cfg["stages"][0]["outputs"] = [path]
    with pytest.raises(ValueError, match="batch-ops"):
        batch.validate_config(cfg)


def test_batch_network():
    for network in ["none", "mlops-platform_clients", "kaggle-quant-collections_ui"]:
        batch.validate_config({**config(), "network": network})
    for network in ["host", "container:x", None, "-bad", ""]:
        with pytest.raises(ValueError, match="network"):
            batch.validate_config({**config(), "network": network})


def test_read_only_retry_cannot_repeat_publication(local_batch, monkeypatch):
    cfg, data, output = local_batch
    cfg["stages"][0]["retries"] = 1
    cfg["stages"][2].update(read_only=True, retries=1)
    calls = []

    def with_options(name, retries, **kwargs):
        def invoke(*args):
            for attempt in range(retries + 1):
                calls.append(name)
                try:
                    return batch.run_stage.fn(*args)
                except RuntimeError:
                    if attempt == retries:
                        raise

        return invoke

    def container(stage, *args):
        if len(calls) == 1 or stage.get("publishes_candidate"):
            raise RuntimeError("external failure")
        return {}

    monkeypatch.setattr(batch.run_stage, "with_options", with_options)
    monkeypatch.setattr(batch, "container", container)
    with pytest.raises(RuntimeError, match="external failure"):
        batch.execute(cfg, data, output)
    assert calls == ["ready", "ready", "gate", "publish"]
