"""Canary integrity, numerical acceptance, and owned-process cleanup guarantees."""

import io
import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from mlops_platform import serving


def model_files(tmp_path):
    model = tmp_path / "source" / "model"
    model.mkdir(parents=True)
    (model / "MLmodel").write_text("fixture metadata; real validation occurs in client runtime")
    (model / "weights.bin").write_bytes(b"preserved trained weights")
    request = tmp_path / "request.json"
    request.write_text(json.dumps({"dataframe_split": {"columns": ["x"], "data": [[2.0]]}}))
    expected = tmp_path / "expected.json"
    expected.write_text(json.dumps({"predictions": [{"score": 4.0}]}))
    return model, Path(sys.executable), request, expected, tmp_path / "canary"


def test_bundle_digest_rejects_mutation_and_external_files(tmp_path):
    args = model_files(tmp_path)
    model = args[0]
    digest = serving.package_digest(model)
    (model / "weights.bin").write_bytes(b"different weights")
    with pytest.raises(ValueError, match="declared digest"):
        serving.verify_model(*args, expected_digest=digest)
    assert not args[-1].exists()
    (model / "external").symlink_to(args[2])
    with pytest.raises(ValueError, match="regular files"):
        serving.package_digest(model)
    (model / "external").unlink()
    (model / "MLmodel").unlink()
    with pytest.raises(ValueError, match="MLflow Model"):
        serving.package_digest(model)


def test_parity_rejects_shape_drift_nonfinite_and_out_of_tolerance():
    result = serving.compare_predictions([[1.0, 2.000001]], [[1.0, 2.0]], atol=1e-5, rtol=0)
    assert result["numeric_values"] == 2
    assert result["maximum_absolute_error"] < 1e-5
    for actual in [[[1.0]], [[1.0, 2.1]], [[1.0, float("nan")]], [[True, 2.0]]]:
        with pytest.raises(ValueError):
            serving.compare_predictions(actual, [[1.0, 2.0]], atol=1e-5, rtol=0)
    with pytest.raises(ValueError, match="fields"):
        serving.compare_predictions({"wrong": 1.0}, {"score": 1.0}, atol=0, rtol=0)


@pytest.mark.parametrize("inference_status", [200, 500])
def test_inference_uses_fresh_copy_and_always_cleans_up(tmp_path, monkeypatch, inference_status):
    args = model_files(tmp_path)
    metadata = {
        "python": "3.12",
        "mlflow": "3.18.0",
        "packages": [["mlflow", "3.18.0"]],
        "signature": {"inputs": "fixture", "outputs": "fixture"},
    }
    monkeypatch.setattr(serving, "runtime_json", lambda *a: metadata)
    process = SimpleNamespace(pid=123, poll=lambda: None)
    launches, cleaned = [], []

    def launch(command, **kwargs):
        launches.append((command, kwargs))
        return process

    def request(endpoint, payload=None, **kwargs):
        if endpoint.endswith("/ping"):
            return 200, b""
        if "invalid_canary_envelope" in payload:
            return 400, b"private error details"
        return inference_status, b'{"predictions": [{"score": 4.0}]}'

    monkeypatch.setenv("MLFLOW_TRACKING_PASSWORD", "must-not-reach-canary")
    monkeypatch.setenv("PYTHONPATH", "/producer-only-code")
    monkeypatch.setattr(serving.subprocess, "Popen", launch)
    monkeypatch.setattr(serving, "check_listener_ownership", lambda *a: False)
    monkeypatch.setattr(serving, "request_json", request)
    monkeypatch.setattr(serving, "stop_server", lambda proc, port: cleaned.append(proc))
    if inference_status == 200:
        result = serving.verify_model(*args, expected_digest=serving.package_digest(args[0]))
        assert result["status"] == "verified"
        assert result["prediction_rows"] == 1
        assert result["parity"]["maximum_absolute_error"] == 0
    else:
        with pytest.raises(ValueError, match="non-success"):
            serving.verify_model(*args)
    assert cleaned == [process]
    command, options = launches[0]
    assert str(args[0]) not in command
    assert command[command.index("--model-uri") + 1] == str(args[-1] / "workspace/model")
    assert options["cwd"] == args[-1] / "workspace"
    assert "MLFLOW_TRACKING_PASSWORD" not in options["env"]
    assert "PYTHONPATH" not in options["env"]
    assert options["start_new_session"] is True
    receipt = json.loads((args[-1] / "receipt.json").read_text())
    assert receipt["cleanup_complete"] is True
    assert receipt["digest_scheme"] == 2
    assert "predictions" not in receipt and "dataframe_split" not in receipt
    assert (args[-1] / "receipt.json").stat().st_mode & 0o077 == 0
    if inference_status == 500:
        assert receipt["status"] == "failed"
        assert receipt["failed_phase"] == "prediction"


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups")
def test_cleanup_kills_child_that_outlives_mlflow_parent():
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    child = (
        "import http.server,signal;signal.signal(signal.SIGTERM,signal.SIG_IGN);"
        f"http.server.HTTPServer(('127.0.0.1',{port}),http.server.BaseHTTPRequestHandler).serve_forever()"
    )
    parent = (
        "import subprocess,sys,time;"
        f"subprocess.Popen([sys.executable,'-c',{child!r}]);time.sleep(60)"
    )
    process = subprocess.Popen(
        [sys.executable, "-c", parent],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 10
        while not serving.port_listening(port):
            assert process.poll() is None
            assert time.monotonic() < deadline
            time.sleep(0.05)
        serving.stop_server(process, port, timeout=0.2)
        assert process.poll() is not None
        assert not serving.port_listening(port)
    finally:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait(timeout=5)


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups")
@pytest.mark.parametrize("sig", ["SIGTERM", "SIGHUP"])
@pytest.mark.parametrize("phase", ["startup", "prediction"])
def test_cli_signal_stops_server_and_records_failure(tmp_path, sig, phase):
    sig = getattr(signal, sig)
    model, _, request, expected, output = model_files(tmp_path)
    runtime = tmp_path / "runtime"
    runtime.write_text(
        f"#!{sys.executable}\n"
        """
import http.server, os, sys, time
from pathlib import Path

if sys.argv[1] == "-c":
    print('{"python":"3.12","mlflow":"stub","packages":[]}')
    sys.exit()

class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()

    def do_POST(self):
        Path("predicting").touch()
        time.sleep(30)

port = int(sys.argv[sys.argv.index("--port") + 1])
if os.fork():
    os.wait()
else:
    server = http.server.HTTPServer(("127.0.0.1", port), Handler)
    Path("ready").write_text(f"{os.getppid()} {port}")
    server.serve_forever()
"""
    )
    runtime.chmod(0o700)
    controller = """
import subprocess, sys, time
from mlops_platform import serving

if sys.argv.pop(1) == "startup":
    popen = subprocess.Popen
    def launch(*args, **kwargs):
        process = popen(*args, **kwargs)
        if kwargs.get("start_new_session"):
            deadline = time.monotonic() + 5
            while not (kwargs["cwd"] / "resume").exists() and time.monotonic() < deadline:
                time.sleep(0.02)
        return process
    subprocess.Popen = launch
serving.cli()
"""
    process = subprocess.Popen(
        [
            sys.executable,
            "-c",
            controller,
            phase,
            "--model",
            model,
            "--python",
            runtime,
            "--request",
            request,
            "--expected",
            expected,
            "--output",
            output,
        ]
    )
    workspace = output / "workspace"
    marker = workspace / ("ready" if phase == "startup" else "predicting")
    ready = workspace / "ready"
    try:
        deadline = time.monotonic() + 10
        while not marker.exists() or not ready.stat().st_size:
            assert process.poll() is None
            assert time.monotonic() < deadline
            time.sleep(0.02)
        pid, port = map(int, ready.read_text().split())
        process.send_signal(sig)
        (workspace / "resume").touch()
        process.wait(timeout=10)
        assert not serving.port_listening(port)
        receipt = json.loads((output / "receipt.json").read_text())
        assert receipt["status"] == "failed"
        assert receipt["cleanup_complete"] is True
        assert receipt["failed_phase"] == phase
        if phase == "prediction":
            assert receipt["listener_ownership_checked"] is (sys.platform == "linux")
        assert process.returncode == 128 + sig
        assert int((output / "server.pid").read_text()) == pid
    finally:
        process.kill()
        process.wait()
        if ready.exists():
            try:
                os.killpg(int(ready.read_text().split()[0]), signal.SIGKILL)
            except ProcessLookupError:
                pass


def test_package_digest_distinguishes_file_boundaries(tmp_path):
    model = model_files(tmp_path)[0]
    (model / "a.bin").write_bytes(b"first")
    (model / "b.bin").write_bytes(b"second")
    digest = serving.package_digest(model)
    (model / "b.bin").unlink()
    (model / "a.bin").write_bytes(b"firstb.bin\0second")
    assert serving.package_digest(model) != digest


@pytest.mark.skipif(sys.platform != "linux", reason="Linux listener ownership")
def test_foreign_listener_receives_no_predictions(tmp_path, monkeypatch):
    import http.server
    import threading

    args = model_files(tmp_path)
    requests = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            self.send_response(200)
            self.end_headers()

        def do_POST(self):
            requests.append(self.path)
            self.send_response(500)
            self.end_headers()

    popen = subprocess.Popen
    stop = serving.stop_server

    def launch(command, **kwargs):
        nonlocal server
        port = int(command[command.index("--port") + 1])
        server = http.server.HTTPServer(("127.0.0.1", port), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return popen([sys.executable, "-c", "import time; time.sleep(30)"], **kwargs)

    def cleanup(process, port):
        server.shutdown()
        server.server_close()
        stop(process, port)

    server = None
    metadata = {"python": "3.12", "mlflow": "stub", "packages": []}
    monkeypatch.setattr(serving, "runtime_json", lambda *a: metadata)
    monkeypatch.setattr(serving.subprocess, "Popen", launch)
    monkeypatch.setattr(serving, "stop_server", cleanup)
    with pytest.raises(RuntimeError, match="listener"):
        serving.verify_model(*args)
    assert requests == ["/ping"]
    receipt = json.loads((args[-1] / "receipt.json").read_text())
    assert receipt["status"] == "failed"
    assert receipt["listener_ownership_checked"] is False


def test_validation_timeout(tmp_path, monkeypatch):
    args = model_files(tmp_path)
    for invalid in (0, float("nan")):
        with pytest.raises(ValueError, match="deadlines"):
            serving.verify_model(*args, validation_timeout=invalid)

    def run(command, **kwargs):
        raise subprocess.TimeoutExpired(command, kwargs["timeout"])

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(subprocess.TimeoutExpired) as error:
        serving.verify_model(*args, validation_timeout=7)
    assert error.value.timeout == 7


@pytest.mark.parametrize("status", [200, 500])
@pytest.mark.parametrize("slow", [True, False])
def test_response_limits(monkeypatch, status, slow):
    now = 0

    class Body(io.BytesIO):
        def read1(self, size):
            nonlocal now
            now += 0.3 if slow else 0
            return super().read1(1 if slow else size)

    def open_response(request, timeout):
        body = Body(b"12345")
        if status == 500:
            raise serving.urllib.error.HTTPError(request.full_url, status, "error", {}, body)
        body.status = status
        return body

    monkeypatch.setattr(serving, "MAX_RESPONSE_BYTES", 4, raising=False)
    monkeypatch.setattr(serving, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(
        serving.urllib.request, "build_opener", lambda *a: SimpleNamespace(open=open_response)
    )
    with pytest.raises(TimeoutError if slow else ValueError):
        serving.request_json("http://127.0.0.1/ping", timeout=0.5)
    if slow:
        assert now == 0.6


def test_late_readiness_stops_server(tmp_path, monkeypatch):
    args = model_files(tmp_path)
    now = 0
    process = SimpleNamespace(pid=123, poll=lambda: None)
    cleaned = []

    def request(endpoint, payload=None, **kwargs):
        nonlocal now
        now = 2
        if payload is not None:
            return (
                (400, b"")
                if "invalid_canary_envelope" in payload
                else (200, b'{"predictions":[{"score":4}]}')
            )
        return 200, b""

    metadata = {"python": "3.12", "mlflow": "stub", "packages": []}
    monkeypatch.setattr(serving, "runtime_json", lambda *a: metadata)
    reservation = MagicMock()
    reservation.return_value.__enter__.return_value.getsockname.return_value = ("127.0.0.1", 1234)
    monkeypatch.setattr(socket, "socket", reservation)
    monkeypatch.setattr(serving, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: process)
    monkeypatch.setattr(serving, "request_json", request)
    monkeypatch.setattr(serving, "check_listener_ownership", lambda *a: False)
    monkeypatch.setattr(serving, "stop_server", lambda proc, port: cleaned.append(proc))
    with pytest.raises(TimeoutError, match="readiness"):
        serving.verify_model(*args, timeout=1)
    assert cleaned == [process]
    assert json.loads((args[-1] / "receipt.json").read_text())["failed_phase"] == "startup"


def test_response_read_uses_remaining_time(monkeypatch):
    now = 0
    transport = SimpleNamespace(timeout=1)

    class Body(io.BytesIO):
        status = 200
        fp = SimpleNamespace(raw=SimpleNamespace(_sock=transport))

        def read1(self, size):
            nonlocal now
            now += min(0.75, transport.timeout)
            return super().read1(1)

    transport.settimeout = lambda seconds: setattr(transport, "timeout", seconds)
    opener = SimpleNamespace(open=lambda request, timeout: Body(b"12"))
    monkeypatch.setattr(serving.urllib.request, "build_opener", lambda *a: opener)
    monkeypatch.setattr(serving, "time", SimpleNamespace(monotonic=lambda: now))
    with pytest.raises(TimeoutError):
        serving.request_json("http://127.0.0.1/ping", timeout=1)
    assert now == 1
