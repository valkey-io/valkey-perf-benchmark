"""Run two scenario configs in sequence on a private Valkey server, which each run restarts."""

import os
import shutil
import socket
import subprocess
import time
from pathlib import Path

import pytest
import valkey

from scenarios import context, lib

pytestmark = pytest.mark.integration


@pytest.fixture
def binaries():
    server = os.environ.get("VALKEY_SERVER") or shutil.which("valkey-server")
    if not server or not os.access(server, os.X_OK):
        pytest.skip("set VALKEY_SERVER or put valkey-server on PATH")
    server = Path(server).resolve()
    bin_dir = Path(os.environ.get("VALKEY_BIN_DIR", server.parent)).resolve()
    benchmark, cli = bin_dir / "valkey-benchmark", bin_dir / "valkey-cli"
    if not all(p.is_file() and os.access(p, os.X_OK) for p in (benchmark, cli)):
        pytest.skip(
            "set VALKEY_BIN_DIR to the directory with matching valkey-benchmark and valkey-cli"
        )
    return server, benchmark, cli


class PrivateServer:
    """A launcher for one valkey-server on its own port, so the test stops only the server it started."""

    config, module_path = {}, None

    def __init__(self, binary, host, port, directory):
        self.argv = [
            str(binary),
            "--port",
            str(port),
            "--bind",
            host,
            "--dir",
            str(directory),
            "--save",
            "",
            "--appendonly",
            "no",
        ]
        self.host, self.port, self.proc = host, port, None

    def launch(self, **_):
        self.proc = subprocess.Popen(self.argv, stdout=subprocess.DEVNULL)
        with valkey.Valkey(host=self.host, port=self.port) as client:
            for _ in range(100):
                try:
                    client.ping()
                    return
                except valkey.ConnectionError:
                    if self.proc.poll() is not None:
                        pytest.fail(f"valkey-server exited with {self.proc.returncode}")
                    time.sleep(0.05)
        pytest.fail("valkey-server did not answer PING")

    def shutdown(self, tls_mode):
        if self.proc is None:
            return
        self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self.proc = None


@pytest.fixture
def server(binaries, tmp_path):
    host = "127.0.0.1"
    with socket.socket() as sock:
        sock.bind((host, 0))
        port = sock.getsockname()[1]
    launcher = PrivateServer(binaries[0], host, port, tmp_path)
    launcher.launch()
    try:
        yield host, port, launcher
    finally:
        launcher.shutdown(False)


def test_compound_and_string_start_fresh(server, binaries, tmp_path, monkeypatch):
    host, port, launcher = server
    _, benchmark, cli = binaries
    # Installed binaries need not belong to a git checkout.
    monkeypatch.setattr(context, "resolve_ref", lambda ref, path: ref)
    monkeypatch.setattr(context, "get_commit_timestamp", lambda sha, path: "timestamp")
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "valkey-cli").symlink_to(cli)
    rw = lib.runner("read-write")
    base = dict(rw.DEFAULTS, port=port, clients=2, duration=1, read_pct=100)

    def execute(cfg):
        rw.check(cfg, "read-write/integration")
        ctx = context.Context(
            cfg,
            host=host,
            valkey_dir=tmp_path,
            benchmark=benchmark,
            results_dir=tmp_path,
            commit="HEAD",
            launcher=launcher,
        )
        (row,) = rw.run(cfg, ctx)
        assert row["status"] == "success" and row["rps"] > 0
        assert row["populate_keys"] == cfg["keyspace"]
        return row

    def client():
        # A new connection each time, since every run restarts the server.
        return valkey.Valkey(host=host, port=port)

    with client() as c:
        c.set("before-first-run", "old")
    started = launcher.proc.pid
    row = execute(
        dict(base, datatype="hash", keyspace=200, items_per_key=5, populate_clients=2)
    )
    assert row["command"] == "HGETALL key:__rand_int__"
    assert launcher.proc.pid != started
    with client() as c:
        assert c.dbsize() == 200
        assert all(c.hlen(f"key:{i:012d}") == 5 for i in range(200))
        c.set("before-second-run", "old")
    row = execute(dict(base, keyspace=20))
    assert row["command"] == "GET"
    with client() as c:
        assert c.dbsize() == 20
        assert not c.exists("before-second-run")
        assert all(c.type(key) == b"string" for key in c.scan_iter())
