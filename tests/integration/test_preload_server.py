"""Run the preload Lua scripts against a real valkey-server.

The server comes from VALKEY_SERVER or valkey-server on PATH, and every test
skips when neither is there. The TTL and expired-member tests also skip when
the server has no SEXPIRE.
"""

import os
import shutil
import socket
import subprocess
import time

import pytest
import valkey

import preload

pytestmark = pytest.mark.integration

SETS, MEMBERS, TTLS = 3, 10, 2


def _server_binary():
    path = os.environ.get("VALKEY_SERVER") or shutil.which("valkey-server")
    return path if path and os.access(path, os.X_OK) else None


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    binary = _server_binary()
    if not binary:
        pytest.skip("no valkey-server (set VALKEY_SERVER or put it on PATH)")
    port = _free_port()
    proc = subprocess.Popen(
        [
            binary,
            "--port",
            str(port),
            "--bind",
            "127.0.0.1",
            "--save",
            "",
            "--appendonly",
            "no",
            "--enable-debug-command",
            "local",
            "--dir",
            str(tmp_path_factory.mktemp("valkey")),
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    client = valkey.Valkey(host="127.0.0.1", port=port, decode_responses=True)
    try:
        for _ in range(100):
            try:
                client.ping()
                break
            except valkey.ConnectionError:
                if proc.poll() is not None:
                    pytest.fail(f"{binary} exited with {proc.returncode}")
                time.sleep(0.05)
        else:
            pytest.fail(f"{binary} did not answer on port {port}")
        yield client
    finally:
        client.close()
        # Stops only the server this fixture started.
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


@pytest.fixture
def client(server):
    server.flushall()
    yield server
    server.flushall()


def _has(client, command):
    client.set_response_callback("COMMAND", lambda response, **_: response)
    return client.execute_command("COMMAND", "INFO", command)[0] is not None


@pytest.fixture
def sexpire(client):
    if not _has(client, "SEXPIRE"):
        pytest.skip("server has no SEXPIRE")
    return client


def _keyspace(ttl=None, interleave=False):
    group = {"prefix": "m", "count": MEMBERS}
    if ttl:
        group["ttl"] = ttl
    keyspace = {
        "type": "set",
        "key_prefix": "s:",
        "sets": SETS,
        "encoding": "listpack",
        "members": [group],
    }
    if interleave:
        keyspace["interleave"] = True
    return keyspace


def _keys():
    return [preload.key_name("s:", i) for i in range(SETS)]


def _member(i):
    return f"m{i:0{preload.INDEX_DIGITS}d}"


@pytest.mark.parametrize("interleave", [False, True])
def test_load_writes_every_member_with_the_encoding(client, interleave):
    written = preload.load(client, [_keyspace(interleave=interleave)])

    assert written == {"members": SETS * MEMBERS, "member_ttls": 0}
    assert sorted(client.keys("*")) == _keys()
    for key in _keys():
        assert client.scard(key) == MEMBERS
        assert client.object("encoding", key) == "listpack"
        assert set(client.smembers(key)) == {_member(i) for i in range(MEMBERS)}


def test_check_reports_the_wrong_encoding_and_size(client):
    preload.load(client, [_keyspace()])
    with pytest.raises(RuntimeError, match="3 of 's:' keys"):
        preload.verify(client, [{**_keyspace(), "encoding": "hashtable"}], False)
    client.sadd(_keys()[1], "extra")
    with pytest.raises(RuntimeError, match="1 of 's:' keys"):
        preload.verify(client, [_keyspace()], check_size=True)


@pytest.mark.parametrize("interleave", [False, True])
def test_load_sets_member_ttls(sexpire, interleave):
    keyspace = _keyspace({"seconds": 100, "count": TTLS}, interleave)
    written = preload.load(sexpire, [keyspace])

    assert written == {"members": SETS * MEMBERS, "member_ttls": SETS * TTLS}
    for key in _keys():
        ttls = sexpire.execute_command(
            "STTL", key, "MEMBERS", MEMBERS, *map(_member, range(MEMBERS))
        )
        assert sum(1 for t in ttls if 0 < int(t) <= 100) == TTLS
        assert sum(1 for t in ttls if int(t) == -1) == MEMBERS - TTLS


def test_expired_members_stay_stored_until_active_expiry_returns(sexpire):
    keyspace = _keyspace({"seconds": 100, "count": TTLS, "expired": True}, True)
    written = preload.load(sexpire, [keyspace])

    assert written["expired_members"] == SETS * TTLS
    for key in _keys():
        assert sexpire.scard(key) == MEMBERS
        visible = sexpire.smismember(key, list(map(_member, range(MEMBERS))))
        assert sum(visible) == MEMBERS - TTLS
    assert (
        preload.finish_expired(sexpire, [keyspace], written["reclaimed_baseline"]) == 0
    )

    # active expiry is back on, so the server reclaims the expired members
    for _ in range(100):
        if all(sexpire.scard(key) == MEMBERS - TTLS for key in _keys()):
            break
        time.sleep(0.05)
    assert [sexpire.scard(key) for key in _keys()] == [MEMBERS - TTLS] * SETS
