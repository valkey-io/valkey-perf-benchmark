"""Measure one predefined valkey-benchmark command per config.

run(cfg, ctx) restarts the server the run started. For a read,
it first populates sequentially with the corresponding write command, such as
SET for GET. It then runs one measured valkey-benchmark process with the same
seed and returns one metrics row for the command.

The cell's ``command`` selects the built-in test, ``data_size`` sets the payload
size in bytes and ``keyspace`` sets the number of possible keys. Each of the
``clients`` connections sends requests at ``pipeline`` depth. ``io_threads``
sets the server's I/O thread count (default 1), ``tls_mode`` selects TLS and
``cluster_mode`` selects cluster or standalone operation.

The measurement runs for ``duration`` seconds or ``requests`` requests after
``warmup`` seconds of inline warm-up.
"""

import random
from typing import Any, Dict, List

from scenarios import lib as scenario_lib
from valkey_benchmark import (
    READ_COMMANDS,
    READ_POPULATE_MAP,
    WRITE_COMMANDS,
    parse_csv_row_for_test,
)

# valkey-benchmark's -t test for each command a config can name. SISMEMBER, ZSCORE and ZRANGE have none, and
# -t lrange runs four LRANGE tests, so LRANGE runs the first of them alone.
TESTS = {
    command: {"LRANGE": "lrange_100"}.get(command, command)
    for command in READ_COMMANDS + WRITE_COMMANDS
    if command not in ("SISMEMBER", "ZSCORE", "ZRANGE")
}
DEFAULTS: Dict[str, Any] = {}
REQUIRED = (
    "command",
    "data_size",
    "keyspace",
    "pipeline",
    "clients",
    "cluster_mode",
    "tls_mode",
    "warmup",
)
# The cell's own fields, each one value. io_threads is checked with them, since it is part of the cell.
CELL_FIELDS = ("command", "data_size", "keyspace", "pipeline", "clients", "io_threads")
RUN_FIELDS = {
    "io_threads",
    "benchmark_threads",
    "server_cpu_range",
    "client_cpu_range",
    "server_configs",
}
FIELDS = set(REQUIRED) | {"requests", "duration"} | set(RUN_FIELDS)
# The settings that make a cell. Every key of server_configs is passed to the server and recorded; the other
# settings, duration and warmup included, stay with the load generator. Neither splits a cell.
IDENTITY = (
    "command",
    "data_size",
    "keyspace",
    "pipeline",
    "clients",
    "io-threads",
    "tls_mode",
    "cluster_mode",
)


def _positive(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and v > 0


def check(cfg: Dict[str, Any], where: str) -> None:
    """Check that the config describes one supported command and a valid measurement length."""
    scenario_lib.check_one_cell(cfg, where)
    scenario_lib.check_run_fields(cfg, where, IDENTITY)
    # A config is one cell, so each of its cell fields is one value: a list would be a cell per value.
    for k in CELL_FIELDS:
        if isinstance(cfg.get(k), list):
            raise ValueError(
                f"{where}: a config is one cell, so {k} is one value, not a list: "
                f"each {k} value is its own config"
            )
    for k in REQUIRED:
        if k not in cfg:
            raise ValueError(f"{where}: missing required key: {k}")
    has_requests = cfg.get("requests") is not None
    has_duration = cfg.get("duration") is not None
    if has_requests == has_duration:
        raise ValueError(f"{where}: give exactly one of 'requests' and 'duration'")
    for k in ("keyspace", "data_size", "pipeline", "clients") + (
        ("requests",) if has_requests else ()
    ):
        if not _positive(cfg[k]):
            raise ValueError(f"{where}: '{k}' must be a positive integer")
    # valkey-benchmark reads --warmup as whole seconds.
    warmup = cfg["warmup"]
    if not (isinstance(warmup, int) and not isinstance(warmup, bool) and warmup >= 0):
        raise ValueError(
            f"{where}: 'warmup' must be a whole number of seconds, 0 or more"
        )
    command = cfg["command"]
    if not isinstance(command, str) or not command.strip():
        raise ValueError(f"{where}: 'command' must be a non-empty string")
    if command in ("MGET", "MSET") and cfg["cluster_mode"]:
        raise ValueError(
            f"{where}: MGET and MSET span slots, so they run with cluster_mode false"
        )
    if command not in TESTS:
        raise ValueError(
            f"{where}: unsupported command: {command}. "
            f"Supported commands: {', '.join(TESTS)}"
        )


def cells(cfg: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The config's one cell, from the config's own values."""
    io_threads = cfg.get("io_threads")
    return [
        {
            "cell": {
                "command": cfg["command"],
                "data_size": cfg["data_size"],
                "keyspace": cfg["keyspace"],
                "pipeline": cfg["pipeline"],
                "clients": cfg["clients"],
                # The server runs one io thread when nothing sets them.
                "io-threads": 1 if io_threads is None else io_threads,
                "tls_mode": cfg["tls_mode"],
                "cluster_mode": cfg["cluster_mode"],
            },
        }
    ]


def row_fields(cfg: Dict[str, Any]) -> Dict[str, Any]:
    """The cell fields a result row does not record by itself: the keyspace, and io-threads, which a row has
    only when the run sets them. A row records the command, data size, pipeline, clients, TLS (as tls) and
    cluster mode.
    """
    (one,) = cells(cfg)
    cell = one["cell"]
    return {"keyspace": cell["keyspace"], "io_threads": cell["io-threads"]}


def _metadata(cfg):
    """Collect the command, load and timing fields used to build the metrics row."""
    return dict(
        command=cfg["command"],
        data_size=cfg["data_size"],
        pipeline=cfg["pipeline"],
        clients=cfg["clients"],
        requests=cfg.get("requests"),
        duration=cfg.get("duration"),
        warmup=cfg["warmup"],
    )


def failed_rows(cfg, ctx, error):
    """Return one failed row for the command with its cell fields and error."""
    return [
        {
            **ctx.processor.build_base_metadata(**_metadata(cfg)),
            **scenario_lib.row_metadata("commands", cfg, "test", cfg["command"]),
            "status": "failed",
            "error": str(error),
        }
    ]


def run(cfg, ctx):
    """Prepare a fresh keyspace, measure the configured command and return its row."""
    ctx.fresh()
    cmd = cfg["command"]
    seed = random.randint(0, 1000000)
    shape = [
        "-r",
        cfg["keyspace"],
        "-d",
        cfg["data_size"],
        "-P",
        cfg["pipeline"],
        "-c",
        cfg["clients"],
    ]
    if cmd in READ_POPULATE_MAP:
        args = [
            "-n",
            cfg.get("requests", cfg["keyspace"]),
            *shape,
            "-t",
            READ_POPULATE_MAP[cmd],
            "--sequential",
        ]
        ctx.run_benchmark(ctx.benchmark_argv(args, seed=seed))
    bound = (
        ["--duration", cfg["duration"]]
        if "duration" in cfg
        else ["-n", cfg["requests"]]
    )
    args = [*bound, *shape, "-t", TESTS[cmd]]
    if cfg["warmup"] > 0:
        args.extend(["--warmup", cfg["warmup"]])
    stdout = ctx.run_benchmark(ctx.benchmark_argv(args, seed=seed))
    row = parse_csv_row_for_test(stdout, cmd)
    if not row:
        raise RuntimeError(f"No CSV result for {cmd}")
    metadata = _metadata(cfg)
    metadata["command"] = row["test"]
    metrics = ctx.processor.create_metrics(row, **metadata)
    if metrics is None:
        raise RuntimeError(f"No metrics for {cmd}")
    return [
        {
            **metrics,
            **scenario_lib.row_metadata("commands", cfg, "test", cfg["command"]),
            "status": "success",
        }
    ]
