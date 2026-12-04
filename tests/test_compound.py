"""Compound datatypes in the read-write scenario: config checks, the populate, the measured commands and the cell."""

import json
from unittest.mock import MagicMock, patch

import pytest

import compound
from scenarios import lib

HASH = "hash-100k-i10-uniform-80-20"
# datatype -> (measured read, measured write) with items_per_key 3
MEASURED = {
    "hash": ("HGETALL key:__rand_int__", "HSET key:__rand_int__ f:0 __data__"),
    "list": ("LRANGE key:__rand_int__ 0 -1", "LSET key:__rand_int__ 0 __data__"),
    "set": ("SMEMBERS key:__rand_int__", "SADD key:__rand_int__ elem:0:__data__"),
    "zset": (
        "ZRANGE key:__rand_int__ 0 -1 WITHSCORES",
        "ZADD key:__rand_int__ 999 elem:0:__data__",
    ),
    "stream": (
        "XRANGE key:__rand_int__ - + COUNT 3",
        "XADD key:__rand_int__ * f __data__",
    ),
}


def _rw():
    return lib.runner("read-write")


def _cfg(**over):
    """A compound config over the read-write DEFAULTS, checked."""
    rw = _rw()
    cfg = dict(rw.DEFAULTS, datatype="hash", items_per_key=3, keyspace=1000)
    cfg.update(clients=10, read_pct=80, item_size=8)
    cfg.update(over)
    cfg = {k: v for k, v in cfg.items() if v is not None}
    rw.check(cfg, "t")
    return cfg


def _refused(match, **over):
    with pytest.raises(ValueError, match=match):
        _cfg(**over)


class TestCheck:
    @pytest.mark.parametrize("dt", ["string", *compound.DATATYPES])
    def test_every_datatype_is_one_value(self, dt):
        over = {"items_per_key": None} if dt == "string" else {}
        assert _cfg(datatype=dt, **over)

    def test_unset_is_string(self):
        rw = _rw()
        base = dict(rw.DEFAULTS, clients=4, read_pct=50)
        rw.check(base, "t")
        string = dict(base, datatype="string")
        rw.check(string, "t")
        assert rw.cells(base) == rw.cells(string)

    def test_unknown_datatype(self):
        _refused(
            r"t: datatype must be one of string, hash, list, set, zset, stream, not 'json'",
            datatype="json",
        )

    def test_a_list_of_datatypes(self):
        _refused("datatype is one value, not a list", datatype=["hash", "set"])

    @pytest.mark.parametrize("items", [None, 0, -1, True, "10", [10]])
    def test_a_compound_datatype_needs_items_per_key(self, items):
        _refused(
            "t: datatype hash needs items_per_key, a positive integer",
            items_per_key=items,
        )

    def test_a_string_cell_takes_no_items_per_key(self):
        _refused("so a string cell takes none", datatype="string", items_per_key=10)
        _refused("so a string cell takes none", datatype=None, items_per_key=10)

    @pytest.mark.parametrize(
        "key, value", [("write", "HSET"), ("read", "HGETALL"), ("write", "SET")]
    )
    def test_a_compound_config_takes_no_write_or_read(self, key, value):
        _refused(
            f"^t: datatype picks the commands, so a config sets no {key}$",
            **{key: value},
        )

    @pytest.mark.parametrize("dt", compound.DATATYPES)
    def test_ttl_is_refused_naming_the_datatype(self, dt):
        write = MEASURED[dt][1].split()[0]
        _refused(
            f"^t: ttl expires keys with EX, which a {dt} cell's {write} does not take, "
            "so ttl runs only with datatype string$",
            datatype=dt,
            ttl=60,
            keysize=20,
        )

    def test_keysize_is_refused(self):
        _refused("t: a hash cell's keys are key:<12 digits>", keysize=20)

    def test_populate_retries_is_refused(self):
        _refused("so it takes no populate_retries", populate_retries=3)

    def test_cluster_mode_is_refused(self):
        _refused("so it runs with cluster_mode false", cluster_mode=True)

    @pytest.mark.parametrize("read_pct", [0, 100])
    def test_a_compound_write_or_read_takes_populate_clients_and_no_mixed_field(
        self, read_pct
    ):
        assert _cfg(read_pct=read_pct, populate_clients=4)
        with pytest.raises(
            ValueError, match="access_pattern need a read_pct from 1 to 99"
        ):
            _cfg(read_pct=read_pct, access_pattern={"zipfian": 1.0})

    def test_a_string_write_still_takes_no_populate_clients(self):
        rw = _rw()
        with pytest.raises(ValueError, match="populate_clients need a read_pct"):
            rw.check(dict(rw.DEFAULTS, clients=4, read_pct=0, populate_clients=2), "t")

    def test_a_config_file_with_a_compound_write_is_refused_with_one_message(
        self, tmp_path, monkeypatch
    ):
        import shutil

        root = tmp_path / "scenarios"
        shutil.copytree(lib.ROOT, root)
        doc = json.loads((root / "read-write" / "configs" / f"{HASH}.json").read_text())
        (root / "read-write" / "configs" / "bad.json").write_text(
            json.dumps(dict(doc, write="HSET"))
        )
        monkeypatch.setattr(lib, "ROOT", root)
        monkeypatch.setattr(lib, "_RUNNERS", {})
        with pytest.raises(
            ValueError,
            match="^read-write/bad: datatype picks the commands, so a config sets no write$",
        ):
            lib.load("read-write", "bad")


class TestCell:
    def test_the_cell_holds_datatype_and_items_per_key(self):
        (one,) = _rw().cells(_cfg(datatype="zset", items_per_key=5, read_pct=50))
        assert "command" not in one["cell"]
        assert (one["cell"]["datatype"], one["cell"]["items_per_key"]) == ("zset", 5)

    def test_items_per_key_and_datatype_split_a_cell(self):
        rw = _rw()
        cells = [
            rw.cells(_cfg(**o))[0]
            for o in ({}, {"items_per_key": 4}, {"datatype": "list"})
        ]
        assert len({json.dumps(c["cell"], sort_keys=True) for c in cells}) == 3

    def test_rows_record_datatype_and_items_per_key(self):
        fields = _rw().row_fields(_cfg())
        assert (fields["datatype"], fields["items_per_key"]) == ("hash", 3)


class TestPopulateCommands:
    @staticmethod
    def _commands(dt, items, size, start, end):
        """The populate stream decoded back into argument lists."""
        data = b"".join(compound.populate_stream(dt, items, size, start, end)).decode()
        out, parts = [], data.split("\r\n")
        i = 0
        while i < len(parts) - 1:
            argc = int(parts[i][1:])
            out.append([parts[i + 2 + 2 * j] for j in range(argc)])
            i += 1 + 2 * argc
        return out

    @pytest.mark.parametrize(
        "dt, expected",
        [
            (
                "hash",
                [
                    ["HSET", "key:000000000005", "f:0", "<p>"],
                    ["HSET", "key:000000000005", "f:1", "<p>"],
                ],
            ),
            (
                "list",
                [
                    ["RPUSH", "key:000000000005", "<p>"],
                    ["RPUSH", "key:000000000005", "<p>"],
                ],
            ),
            (
                "set",
                [
                    ["SADD", "key:000000000005", "elem:0:<p>"],
                    ["SADD", "key:000000000005", "elem:1:<p>"],
                ],
            ),
            (
                "zset",
                [
                    ["ZADD", "key:000000000005", "0", "elem:0:<p>"],
                    ["ZADD", "key:000000000005", "1", "elem:1:<p>"],
                ],
            ),
            (
                "stream",
                [
                    ["XADD", "key:000000000005", "*", "f", "<p>"],
                    ["XADD", "key:000000000005", "*", "f", "<p>"],
                ],
            ),
        ],
    )
    def test_each_datatype_writes_items_per_key_items_of_one_payload(
        self, dt, expected
    ):
        p = compound.payload(6)
        got = self._commands(dt, 2, 6, 5, 7)
        assert len(got) == 4
        want = [[a.replace("<p>", p) for a in c] for c in expected]
        assert got[:2] == want
        assert got[2][1] == "key:000000000006"

    def test_the_payload_is_item_size_bytes_of_valkey_benchmarks_data(self):
        """genBenchmarkRandomData's first 8 bytes from its seed of 1234."""
        p = compound.payload(64)
        assert len(p) == 64 and p == compound.payload(64)
        assert all("0" <= ch <= "o" for ch in p)
        state, first = 1234, ""
        for _ in range(8):
            state = (state * 1103515245 + 12345) % 2**32
            first += chr(48 + ((state >> 16) & 63))
        assert p[:8] == first

    def test_a_long_run_comes_in_chunks(self):
        chunks = list(compound.populate_stream("hash", 10, 1000, 0, 500))
        assert len(chunks) > 1
        assert sum(c.count(b"HSET") for c in chunks) == 5000

    @pytest.mark.parametrize(
        "keyspace, clients, expected",
        [
            (10, 3, [(0, 4), (4, 7), (7, 10)]),
            # One stream per populate client: 6 clients get 6 nonempty runs, not 5.
            (10, 6, [(0, 2), (2, 4), (4, 6), (6, 8), (8, 9), (9, 10)]),
            (10, 1, [(0, 10)]),
            (3, 5, [(0, 1), (1, 2), (2, 3)]),
        ],
    )
    def test_the_keys_are_split_across_populate_clients(
        self, keyspace, clients, expected
    ):
        assert compound.slices(keyspace, clients) == expected

    def test_pipe_result(self):
        out = "All data transferred. Waiting for the last reply...\nLast reply received from server.\nerrors: 2, replies: 30\n"
        assert compound.pipe_result(out) == (2, 30)
        with pytest.raises(ValueError):
            compound.pipe_result("")


@pytest.fixture
def ctx(scenario_context):
    return scenario_context(_cfg())


class TestPopulateRun:
    def _popen(self, outputs, written):
        """A Popen stand-in: each valkey-cli --pipe prints the next of ``outputs`` (stdout, stderr, exit)."""
        outputs = list(outputs)

        def make(cmd, stdin, stdout, stderr, cwd):
            out, err, code = outputs.pop(0)
            proc = MagicMock()
            buf = bytearray()
            written.append((cmd, cwd, buf))
            proc.stdin.write.side_effect = buf.extend
            proc.returncode = code

            def wait():
                stdout.write(out.encode())
                stderr.write(err.encode())

            proc.wait.side_effect = wait
            return proc

        return make

    def _run(self, ctx, outputs, dbsize):
        written = []
        ctx.dbsize = MagicMock(return_value=dbsize)
        with patch(
            "compound.subprocess.Popen",
            side_effect=self._popen(outputs, written),
        ):
            compound.populate(ctx, "set", 2, 4, 10, 3)
        return written

    def test_a_full_populate_passes(self, ctx):
        ok = [("errors: 0, replies: 8\n", "", 0)] * 2 + [
            ("errors: 0, replies: 4\n", "", 0)
        ]
        written = self._run(ctx, ok, 10)
        assert len(written) == 3
        cmd, cwd, _ = written[0]
        assert cmd == [str(ctx.cli), "-h", "127.0.0.1", "-p", "6379", "--pipe"]
        assert cwd == ctx.valkey_dir
        keys = sorted(
            k
            for _, _, buf in written
            for k in bytes(buf).decode().split("\r\n")
            if k.startswith("key:")
        )
        assert keys == sorted(f"key:{i:012d}" for i in range(10) for _ in range(2))

    def test_the_pipe_runs_on_the_client_cpus_with_tls(self, ctx):
        ctx.client_cpus = "4-7"
        ctx.tls = True
        cmd = compound._cli_pipe_command(ctx)
        assert cmd[:3] == ["taskset", "-c", "4-7"]
        assert cmd[cmd.index("--tls") :] == [
            "--tls",
            "--cert",
            "./tests/tls/valkey.crt",
            "--key",
            "./tests/tls/valkey.key",
            "--cacert",
            "./tests/tls/ca.crt",
            "--pipe",
        ]

    @pytest.mark.parametrize(
        "outputs, dbsize, match",
        [
            # an OOM reject
            (
                [
                    (
                        "errors: 1, replies: 8\n",
                        "OOM command not allowed when used memory > 'maxmemory'.\n",
                        1,
                    )
                ]
                + [
                    ("errors: 0, replies: 8\n", "", 0),
                    ("errors: 0, replies: 4\n", "", 0),
                ],
                10,
                r"datatype=set keys=10/10 replies=20/20 errors=1 oom_rejects=1; first errors: \[\"OOM",
            ),
            # a short keyspace with no error
            (
                [("errors: 0, replies: 8\n", "", 0)] * 2
                + [("errors: 0, replies: 4\n", "", 0)],
                9,
                "keys=9/10",
            ),
            # a pipe that ended before every reply
            (
                [("errors: 0, replies: 8\n", "", 0)] * 2
                + [("", "Error reading replies from server\n", 1)],
                10,
                "replies=16/20 errors=1",
            ),
        ],
    )
    def test_a_short_populate_fails_the_cell(self, ctx, outputs, dbsize, match):
        with pytest.raises(RuntimeError, match=match):
            self._run(ctx, outputs, dbsize)

    def test_a_missing_valkey_cli_fails_the_cell(self, ctx):
        ctx.dbsize = MagicMock(return_value=0)
        with patch(
            "compound.subprocess.Popen",
            side_effect=FileNotFoundError("src/valkey-cli"),
        ):
            with pytest.raises(RuntimeError, match="FileNotFoundError: src/valkey-cli"):
                compound.populate(ctx, "set", 2, 4, 10, 3)


@pytest.mark.parametrize("dt", compound.DATATYPES)
def test_mixed_commands_for_each_datatype(dt, scenario_context, monkeypatch):
    cfg = _cfg(datatype=dt, access_pattern={"zipfian": 1.0}, pipeline=4)
    ctx = scenario_context(cfg)
    monkeypatch.setattr(compound, "populate", lambda *args: None)
    rows = _rw().run(cfg, ctx)
    for argv, row, cmd in zip(ctx.argvs, rows, reversed(MEASURED[dt])):
        assert argv[argv.index("-r") + 1] == "1000"
        assert argv[argv.index("-P") + 1] == "4"
        assert argv[argv.index("-d") + 1] == "8"
        assert argv[argv.index("--zipfian") + 1] == "1.0"
        assert argv[argv.index("--") + 1 :] == cmd.split()
        assert row["command"] == cmd
