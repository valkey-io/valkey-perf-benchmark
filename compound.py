"""Compound-type keyspaces: hashes, lists, sets, sorted sets and streams.

A compound keyspace is ``keyspace`` keys named ``key:<12-digit index>``, the keys valkey-benchmark's ``-r``
gives ``key:__rand_int__``, each holding ``items_per_key`` items of one ``item_size`` byte payload, written as
the data tiering mixed-rw workload writes them: ``HSET key f:<i> <payload>``, ``RPUSH key <payload>``,
``SADD key elem:<i>:<payload>``, ``ZADD key <i> elem:<i>:<payload>`` and ``XADD key * f <payload>``. The
measured read takes the whole key and the measured write changes one item (``MEASURED``), or for a stream
appends one, with valkey-benchmark's ``__data__`` as the payload.

The keyspace is loaded as a valkey-cli --pipe stream per populate client, each over its own run of keys, and
the load is checked: no error reply, a reply for every command, and DBSIZE at the keyspace.
"""

import logging
import re
import subprocess
import tempfile
import threading
from typing import Iterator, List, Optional, Tuple

DATATYPES = ("hash", "list", "set", "zset", "stream")
KEY = "key:%012d"

# datatype -> (measured read, measured write), the commands the data tiering mixed-rw workload runs.
MEASURED = {
    "hash": ("HGETALL key:__rand_int__", "HSET key:__rand_int__ f:0 __data__"),
    "list": ("LRANGE key:__rand_int__ 0 -1", "LSET key:__rand_int__ 0 __data__"),
    "set": ("SMEMBERS key:__rand_int__", "SADD key:__rand_int__ elem:0:__data__"),
    "zset": (
        "ZRANGE key:__rand_int__ 0 -1 WITHSCORES",
        "ZADD key:__rand_int__ 999 elem:0:__data__",
    ),
    "stream": (
        "XRANGE key:__rand_int__ - + COUNT {items_per_key}",
        "XADD key:__rand_int__ * f __data__",
    ),
}

# A pipe stream is written in chunks of about this many bytes.
CHUNK_BYTES = 1 << 20

PIPE_RESULT = re.compile(r"errors: (\d+), replies: (\d+)")


def read_command(datatype: str, items_per_key: int) -> str:
    return MEASURED[datatype][0].format(items_per_key=items_per_key)


def write_command(datatype: str) -> str:
    return MEASURED[datatype][1]


def populate_args(datatype: str, i: int, payload: str) -> Tuple[str, ...]:
    """The command that writes item ``i`` of a key, without the key."""
    if datatype == "hash":
        return ("HSET", f"f:{i}", payload)
    if datatype == "list":
        return ("RPUSH", payload)
    if datatype == "set":
        return ("SADD", f"elem:{i}:{payload}")
    if datatype == "zset":
        return ("ZADD", str(i), f"elem:{i}:{payload}")
    if datatype == "stream":
        return ("XADD", "*", "f", payload)
    raise ValueError(f"unknown datatype {datatype!r}")


def payload(size: int) -> str:
    """``size`` bytes of valkey-benchmark's own data (genBenchmarkRandomData), the bytes the first ``__data__``
    of a measured write gets, so a set or sorted-set write of item 0 finds the member the populate wrote.
    """
    state, out = 1234, []
    for _ in range(size):
        state = (state * 1103515245 + 12345) & 0xFFFFFFFF
        out.append(chr(ord("0") + ((state >> 16) & 63)))
    return "".join(out)


def _bulk(arg: str) -> bytes:
    data = arg.encode()
    return b"$%d\r\n%s\r\n" % (len(data), data)


def populate_stream(
    datatype: str, items_per_key: int, item_size: int, start: int, end: int
) -> Iterator[bytes]:
    """The RESP commands that write keys ``start`` to ``end - 1``, in chunks for valkey-cli --pipe."""
    value = payload(item_size)
    # Every command is its header, the key and the rest of its arguments, and only the key changes.
    parts = []
    for i in range(items_per_key):
        name, *rest = populate_args(datatype, i, value)
        parts.append(
            (
                b"*%d\r\n" % (len(rest) + 2) + _bulk(name),
                b"".join(_bulk(a) for a in rest),
            )
        )
    chunk: List[bytes] = []
    size = 0
    for k in range(start, end):
        key = _bulk(KEY % k)
        for head, tail in parts:
            chunk += (head, key, tail)
            size += len(head) + len(key) + len(tail)
        if size >= CHUNK_BYTES:
            yield b"".join(chunk)
            chunk, size = [], 0
    if chunk:
        yield b"".join(chunk)


def slices(keyspace: int, clients: int) -> List[Tuple[int, int]]:
    """Each populate client's run of keys: one nonempty run per client (per key when there are fewer keys),
    the first keyspace % runs of them one key longer."""
    runs = min(keyspace, clients)
    per, extra = divmod(keyspace, runs)
    bounds = [0]
    for i in range(runs):
        bounds.append(bounds[-1] + per + (i < extra))
    return list(zip(bounds, bounds[1:]))


def pipe_result(output: str) -> Tuple[int, int]:
    """The error and reply counts valkey-cli --pipe prints when it ends, or ValueError when it printed none."""
    found = PIPE_RESULT.findall(output)
    if not found:
        raise ValueError("valkey-cli --pipe printed no error and reply counts")
    errors, replies = found[-1]
    return int(errors), int(replies)


def _cli_pipe_command(ctx):
    """Build the valkey-cli --pipe argv with the run's connection and CPU settings."""
    from scenarios.context import TLS_ARGS

    argv = ["taskset", "-c", ctx.client_cpus] if ctx.client_cpus else []
    argv.extend([str(ctx.cli), "-h", ctx.host, "-p", str(ctx.port)])
    if ctx.tls:
        argv.extend(TLS_ARGS)
    return argv + ["--pipe"]


def _pipe_keys(ctx, datatype, items_per_key, item_size, start: int, end: int) -> dict:
    """Write keys ``start`` to ``end - 1`` of a compound keyspace through one valkey-cli --pipe, and return
    its error and reply counts with its first error replies."""
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        # Both go to files, so a stream of error replies never fills a pipe and stalls the load.
        proc = subprocess.Popen(
            _cli_pipe_command(ctx),
            stdin=subprocess.PIPE,
            stdout=out,
            stderr=err,
            cwd=ctx.valkey_dir,
        )
        try:
            for chunk in populate_stream(
                datatype,
                items_per_key,
                item_size,
                start,
                end,
            ):
                proc.stdin.write(chunk)
        except BrokenPipeError:
            pass  # valkey-cli ended early; its counts and exit say why
        finally:
            try:
                proc.stdin.close()
            except BrokenPipeError:
                pass
            proc.wait()
        out.seek(0)
        err.seek(0)
        text = out.read().decode(errors="replace")
        lines = err.read().decode(errors="replace").splitlines()
    try:
        errors, replies = pipe_result(text)
    except ValueError:
        errors, replies = 1, 0
    return {
        "errors": errors,
        "replies": replies,
        "oom": sum(line.startswith("OOM") for line in lines),
        "first": lines[:3],
        "exit": proc.returncode,
    }


def populate(
    ctx, datatype, items_per_key, item_size, keyspace, populate_clients
) -> None:
    """Load ``keyspace`` keys of ``items_per_key`` items each across ``populate_clients`` valkey-cli --pipe
    streams. An error reply, a missing reply or a DBSIZE short of the keyspace fails the scenario.
    A retry would append to lists and streams."""
    runs = slices(keyspace, populate_clients)
    logging.info(
        f"Populating {keyspace} {datatype} keys x {items_per_key} items "
        f"over {len(runs)} valkey-cli --pipe stream(s)"
    )
    results: List[Optional[dict]] = [None] * len(runs)

    def load(n: int, start: int, end: int) -> None:
        """Load one stream's key range and record its replies or failure."""
        try:
            results[n] = _pipe_keys(ctx, datatype, items_per_key, item_size, start, end)
        except Exception as e:  # reported with the others below
            results[n] = {"errors": 1, "replies": 0, "oom": 0}
            results[n].update(first=[f"{type(e).__name__}: {e}"], exit=-1)

    threads = [
        threading.Thread(target=load, args=(n, s, e)) for n, (s, e) in enumerate(runs)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    done = [r for r in results if r is not None]
    errors = sum(r["errors"] for r in done)
    replies = sum(r["replies"] for r in done)
    oom = sum(r["oom"] for r in done)
    failed = [r for r in done if r["exit"] != 0]
    first = [line for r in done for line in r["first"]][:3]
    expected = keyspace * items_per_key
    keys = ctx.dbsize()
    logging.info(
        f"Populate: DBSIZE={keys}/{keyspace} replies={replies}/{expected} "
        f"errors={errors} oom={oom}"
    )
    if errors or failed or replies < expected or keys < keyspace:
        raise RuntimeError(
            "Populate for scenario 'read-write' failed: "
            f"datatype={datatype} keys={keys}/{keyspace} "
            f"replies={replies}/{expected} errors={errors} oom_rejects={oom}"
            + (f"; first errors: {first}" if first else "")
        )
