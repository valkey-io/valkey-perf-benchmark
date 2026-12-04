"""Measure writes, reads or both over one keyspace per config.

run(cfg, ctx) restarts the server the run started. A string
write starts on the empty server. String reads and mixed string runs first
populate with SET. Every compound run loads its keys through valkey-cli --pipe
before measurement. The scenario runs valkey-benchmark for ``duration`` seconds
and returns one row per measured process. A mixed run starts the write and read
processes together and returns their rows in that order.

The cell's ``datatype`` selects the read and write commands. Strings (the default)
use GET and SET. Hashes, lists, sets, sorted sets and streams start with
``items_per_key`` items in each key. ``keyspace`` sets the number of possible keys
and ``item_size`` sets payload bytes per item, recorded as ``data_size``.

Each of the ``clients`` connections sends requests at ``pipeline`` depth.
``read_pct`` gives the percentage of connections that read. The rest write,
and the split must give whole connections. ``access_pattern`` selects uniform
keys by default or a Zipfian distribution for mixed runs. In a mixed string
run, ``ttl`` sets the expiry in seconds after each write. ``io_threads`` sets the
server's I/O thread count (default 1), ``tls_mode`` selects TLS and ``cluster_mode``
selects cluster or standalone operation. Compound runs require standalone mode.
"""

import logging
import math
import random
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List

import compound
from scenarios import lib as scenario_lib
from valkey_benchmark import (
    POPULATE_RETRY_SLEEP_SECONDS,
    parse_csv_row,
    parse_csv_row_for_test,
)

DATATYPES = ("string",) + compound.DATATYPES
DEFAULTS: Dict[str, Any] = {
    "keyspace": 10000,
    "item_size": 64,
    "pipeline": 1,
    "duration": 15,
    "tls_mode": False,
    "cluster_mode": False,
}
RUN_FIELDS = {
    "test_name",
    "port",
    "cluster_mode",
    "tls_mode",
    "build_args",
    "io_threads",
    "cpu_allocation",
    "server_configs",
    "per_second_sampling",
}
# Fields only a mixed config (read_pct from 1 to 99) takes.
MIXED_FIELDS = {"access_pattern", "keysize", "ttl"}
MIXED_FIELDS |= {"populate_clients", "populate_retries"}
# Fields that are gone, and what replaced them. check() refuses each with that message, so a config that
# still has mix is told what to write instead of only that the field is unknown.
REMOVED = {
    "restart_before": "every config starts from a fresh server, so a config sets no restart_before",
    "mix": "mix is replaced by clients (the total) and read_pct (the percentage that read)",
    "id": "a cell has no id: it is named by its fields",
    "write": "datatype picks the commands, so a config sets no write",
    "read": "datatype picks the commands, so a config sets no read",
}
FIELDS = set(RUN_FIELDS) | MIXED_FIELDS | {"clients", "read_pct"} | set(REMOVED)
FIELDS |= {"datatype", "items_per_key"}
RAND = "__rand_int__"
# The settings that make a cell. Every key of server_configs is passed to the server and recorded, as the
# build and CPU settings are used to set the run up; the rest, keysize and duration included, stay with the
# load generator. None of them splits a cell.
IDENTITY = (
    "datatype",
    "items_per_key",
    "data_size",
    "keyspace",
    "pipeline",
    "clients",
    "read_pct",
    "access_pattern",
    "ttl",
    "io-threads",
    "tls_mode",
    "cluster_mode",
)


def _positive(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and v > 0


def _positive_number(v) -> bool:
    """A finite JSON number over zero. A boolean is not one, though Python counts it as an int, and a number
    too large for a float (1e400 reads as infinity) is not finite."""
    if isinstance(v, bool) or not isinstance(v, (int, float)) or v <= 0:
        return False
    try:
        return math.isfinite(float(v))
    except OverflowError:
        return False


def _datatype(cfg: Dict[str, Any]) -> str:
    return cfg.get("datatype", "string")


def _compound(cfg: Dict[str, Any]) -> bool:
    return _datatype(cfg) != "string"


def _pattern(cfg: Dict[str, Any]) -> Any:
    """The key distribution a config or cell runs, ``"uniform"`` when it sets none. A zipfian alpha is one
    number form, a float, so ``{"zipfian": 1}`` and ``{"zipfian": 1.0}`` are the same cell.
    """
    pattern = cfg.get("access_pattern")
    if isinstance(pattern, dict):
        return {"zipfian": float(pattern["zipfian"])}
    return "uniform" if pattern is None else pattern


def _check_access_pattern(cfg: Dict[str, Any], where: str) -> None:
    pattern = cfg.get("access_pattern")
    if pattern is None or pattern == "uniform":
        return
    if (
        not isinstance(pattern, dict)
        or set(pattern) != {"zipfian"}
        or not _positive_number(pattern["zipfian"])
    ):
        raise ValueError(
            f'{where}: access_pattern must be "uniform" or {{"zipfian": <alpha>}} '
            "with a positive, finite alpha"
        )


def _check_split(cfg: Dict[str, Any], where: str) -> None:
    """clients is the total and read_pct the whole percentage of it that reads, and the two must split into
    whole connections: nothing is rounded."""
    clients, read_pct = cfg.get("clients"), cfg.get("read_pct")
    if not _positive(clients):
        raise ValueError(f"{where}: clients must be a positive integer")
    if (
        not isinstance(read_pct, int)
        or isinstance(read_pct, bool)
        or not 0 <= read_pct <= 100
    ):
        raise ValueError(
            f"{where}: read_pct must be a whole number from 0 to 100, not {read_pct!r}"
        )
    if clients * read_pct % 100:
        raise ValueError(
            f"{where}: clients {clients} and read_pct {read_pct} do not split into whole "
            f"connections ({clients * read_pct / 100:g} would read)"
        )


def _mixed_config(cfg: Dict[str, Any]) -> bool:
    """Whether the config runs writes and reads at once: a read_pct over 0 and under 100."""
    return 0 < cfg["read_pct"] < 100


def client_processes(cfg: Dict[str, Any]) -> int:
    """The valkey-benchmark processes a run measures with at once, each on its own client CPUs: the write and
    the read of a mixed config, else one."""
    return 2 if _mixed_config(cfg) else 1


def _check_mixed(cfg: Dict[str, Any], where: str) -> None:
    _check_access_pattern(cfg, where)
    ks = cfg.get("keysize")
    if ks is not None and not _positive(ks):
        raise ValueError(f"{where}: keysize must be a positive integer")
    if cfg.get("ttl") is not None:
        if not _positive(cfg["ttl"]):
            raise ValueError(f"{where}: ttl must be a positive integer")
        if ks is None or ks <= len(RAND):
            raise ValueError(f"{where}: ttl needs a keysize over {len(RAND)}")


def _check_datatype(cfg: Dict[str, Any], where: str) -> None:
    """datatype is one of DATATYPES, string when unset. A compound datatype needs items_per_key and sets its own
    keys and populate, so it takes no ttl, keysize or populate_retries."""
    dt = cfg.get("datatype", "string")
    if isinstance(dt, list):
        raise ValueError(
            f"{where}: a config is one cell, so datatype is one value, not a list: "
            "each datatype is its own config"
        )
    if dt not in DATATYPES:
        raise ValueError(
            f"{where}: datatype must be one of {', '.join(DATATYPES)}, not {dt!r}"
        )
    items = cfg.get("items_per_key")
    if dt == "string":
        if items is not None:
            raise ValueError(
                f"{where}: items_per_key is the items in each key of a compound datatype "
                f"({', '.join(compound.DATATYPES)}), so a string cell takes none"
            )
        return
    if not _positive(items):
        raise ValueError(
            f"{where}: datatype {dt} needs items_per_key, a positive integer"
        )
    if cfg.get("ttl") is not None:
        raise ValueError(
            f"{where}: ttl expires keys with EX, which a {dt} cell's {compound.write_command(dt).split()[0]} does not take, "
            "so ttl runs only with datatype string"
        )
    if cfg.get("keysize") is not None:
        raise ValueError(
            f"{where}: a {dt} cell's keys are key:<12 digits>, the keys its populate writes, "
            "so it takes no keysize"
        )
    if cfg.get("populate_retries") is not None:
        raise ValueError(
            f"{where}: a {dt} populate is checked once and fails the cell when it falls short, "
            "since a rerun would add to its keys, so it takes no populate_retries"
        )
    if cfg.get("cluster_mode"):
        raise ValueError(
            f"{where}: a {dt} cell populates through valkey-cli --pipe, which does not follow "
            "cluster redirects, so it runs with cluster_mode false"
        )


def _check_removed(doc: Dict[str, Any], where: str) -> None:
    for k in sorted(set(doc) & set(REMOVED)):
        raise ValueError(f"{where}: {REMOVED[k]}")


def check(cfg: Dict[str, Any], where: str) -> None:
    """Check that the config describes one valid cell for its datatype and read percentage."""
    scenario_lib.check_run_fields(cfg, where, IDENTITY)
    scenario_lib.check_one_cell(cfg, where)
    _check_removed(cfg, where)
    # A config is one cell, and io-threads is part of a cell, so a list of them would be a cell per value.
    if isinstance(cfg.get("io_threads"), list):
        raise ValueError(
            f"{where}: a config is one cell, so io_threads is one number, not a list: "
            "each io-threads value is its own config"
        )
    for k in ("populate_clients", "populate_retries"):
        if cfg.get(k) is not None and not _positive(cfg[k]):
            raise ValueError(f"{where}: {k} must be a positive integer")
    # Without read_pct a config would run a write and then a read, which are two cells.
    if cfg.get("read_pct") is None:
        raise ValueError(
            f"{where}: a config is one cell, so it sets read_pct: 0 runs the write, 100 the read "
            "and 1 to 99 both at once; a write and then a read are two configs"
        )
    for k in ("keyspace", "item_size", "pipeline"):
        if not _positive(cfg[k]):
            raise ValueError(f"{where}: {k} must be a positive integer")
    _check_datatype(cfg, where)
    _check_split(cfg, where)
    if _mixed_config(cfg):
        _check_mixed(cfg, where)
        return
    # Pure reads also populate. Compound configs accept the stream count for their load.
    extra = sorted(
        k
        for k in MIXED_FIELDS
        if cfg.get(k) is not None
        and not (k == "access_pattern" and cfg[k] == "uniform")
        and not (k == "populate_clients" and (_compound(cfg) or cfg["read_pct"] == 100))
        and not (k == "populate_retries" and cfg["read_pct"] == 100)
    )
    if extra:
        raise ValueError(f"{where}: {', '.join(extra)} need a read_pct from 1 to 99")


def cells(cfg: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Return the fields that identify the config's single cell."""
    return [
        {
            "cell": {
                "datatype": _datatype(cfg),
                "items_per_key": cfg.get("items_per_key"),
                "data_size": cfg["item_size"],
                "keyspace": cfg["keyspace"],
                "pipeline": cfg["pipeline"],
                "clients": cfg["clients"],
                "read_pct": cfg["read_pct"],
                "access_pattern": _pattern(cfg),
                "ttl": cfg.get("ttl"),
                "io-threads": cfg.get("io_threads") or 1,
                "cluster_mode": cfg["cluster_mode"],
                "tls_mode": cfg["tls_mode"],
            }
        }
    ]


def row_fields(cfg: Dict[str, Any]) -> Dict[str, Any]:
    """The cell fields a result row does not record by itself. A row records the data size, pipeline, TLS
    (as tls) and cluster mode, and its own command and clients: a mixed row's are its side's, so the cell's clients is
    total_clients. io-threads is on a row only when the run sets them."""
    (one,) = cells(cfg)
    cell = one["cell"]
    return {
        "datatype": cell["datatype"],
        "items_per_key": cell["items_per_key"],
        "keyspace": cell["keyspace"],
        "read_pct": cell["read_pct"],
        "total_clients": cell["clients"],
        "access_pattern": cell["access_pattern"],
        "ttl": cell["ttl"],
        "io_threads": cell["io-threads"],
    }


def _commands(cfg):
    """Return the write and read commands for the datatype and any string key expiry."""
    if _compound(cfg):
        return compound.write_command(cfg["datatype"]), compound.read_command(
            cfg["datatype"], cfg["items_per_key"]
        )
    if "ttl" in cfg:
        key = "a" * (cfg["keysize"] - len(RAND)) + RAND
        return f"SET {key} __data__ EX {cfg['ttl']}", f"GET {key}"
    return "SET", "GET"


def _sides(cfg):
    """Split the clients into measured phases, each with its command and connection count."""
    write, read = _commands(cfg)
    clients = cfg["clients"]
    reads = clients * cfg["read_pct"] // 100
    if not reads:
        return [("write", write, clients)]
    if reads == clients:
        return [("read", read, clients)]
    return [("mixed_write", write, clients - reads), ("mixed_read", read, reads)]


def _argv(cfg, ctx, command, clients, *, populate=False, cpus=None, seed=None):
    """Build valkey-benchmark arguments for sequential population or timed measurement."""
    args = ["-n", cfg["keyspace"]] if populate else ["--duration", cfg["duration"]]
    args.extend(
        [
            "-r",
            cfg["keyspace"],
            "-d",
            cfg["item_size"],
            "-P",
            cfg["pipeline"],
            "-c",
            clients,
        ]
    )
    custom = " " in command
    if not custom:
        args.extend(["-t", command])
    if populate:
        args.append("--sequential")
    else:
        pattern = _pattern(cfg)
        if isinstance(pattern, dict):
            args.extend(["--zipfian", pattern["zipfian"]])
    if "keysize" in cfg and not custom:
        args.extend(["--keysize", cfg["keysize"]])
    return ctx.benchmark_argv(
        args, cpus=cpus, seed=seed, command=command if custom else None
    )


def _populate_strings(cfg, ctx, seed):
    """Load string keys sequentially and check DBSIZE on each attempt when retries are enabled."""
    write, _ = _commands(cfg)
    argv = _argv(
        cfg,
        ctx,
        write,
        cfg.get("populate_clients", cfg["clients"]),
        populate=True,
        seed=seed,
    )
    retries = cfg.get("populate_retries", 0)
    if not retries:
        ctx.run_benchmark(argv)
        return

    for attempt in range(retries + 1):
        try:
            ctx.run_benchmark(argv)
            succeeded = True
        except subprocess.CalledProcessError as error:
            logging.warning("Populate attempt %d failed: %s", attempt + 1, error)
            succeeded = False
        count = ctx.dbsize()
        if succeeded and count >= cfg["keyspace"]:
            return
        if attempt < retries:
            time.sleep(POPULATE_RETRY_SLEEP_SECONDS)
    raise RuntimeError(
        f"Populate for scenario 'read-write' failed: loaded {count} of {cfg['keyspace']} keys after {retries + 1} attempts"
    )


def _populate(cfg, ctx, seed):
    """Load the keyspace the measured run reads or changes. A string write (read_pct 0) needs none; a compound
    write changes one item of an existing key (a stream write appends one), so its keyspace is loaded too. Returns the memory the load added.
    """
    if not cfg["read_pct"] and not _compound(cfg):
        return {}
    before = ctx.keys_and_used_memory()
    if _compound(cfg):
        compound.populate(
            ctx,
            cfg["datatype"],
            cfg["items_per_key"],
            cfg["item_size"],
            cfg["keyspace"],
            cfg.get("populate_clients", 1),
        )
    else:
        _populate_strings(cfg, ctx, seed)
    after = ctx.keys_and_used_memory()
    if before is None or after is None:
        return {}
    keys, delta = after[0] - before[0], after[1] - before[1]
    loaded = {"populate_keys": keys, "populate_used_memory_mb": round(delta / 1e6, 3)}
    if keys > 0:
        loaded["populate_bytes_per_key"] = round(delta / keys, 1)
    return loaded


def _run_pair(ctx, argvs):
    """Run the mixed write and read processes concurrently and return their stdout in order."""
    processes = []
    try:
        for argv in argvs:
            processes.append(ctx.start_benchmark(argv))
        # Drain both clients while they are measuring so a full output pipe
        # cannot stall one side of the workload.
        with ThreadPoolExecutor(max_workers=len(processes)) as pool:
            pending = [pool.submit(process.communicate) for process in processes]
            results = [future.result() for future in pending]
        for process, (_, stderr) in zip(processes, results):
            if process.returncode:
                raise RuntimeError(
                    f"Mixed benchmark exited with {process.returncode}: {stderr.strip()}"
                )
        return [stdout for stdout, _ in results]
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.communicate()


def _metadata(cfg, command, clients):
    """Collect the command, connection count, payload size, pipeline and timing for one row."""
    return dict(
        command=command,
        clients=clients,
        data_size=cfg["item_size"],
        pipeline=cfg["pipeline"],
        duration=cfg["duration"],
        warmup=0,
    )


def _side_cpus(ctx, sides, i):
    """The client CPUs a row records: a mixed side's own, since each side runs on its own CPUs."""
    cpus = ctx.process_cpus(i) if len(sides) == 2 else None
    return {"env_client_cpu_range": cpus} if cpus else {}


def failed_rows(cfg, ctx, error):
    """Return a failed row for each measured side with its cell fields and error."""
    sides = _sides(cfg)
    return [
        {
            **ctx.processor.build_base_metadata(**_metadata(cfg, command, clients)),
            **_side_cpus(ctx, sides, i),
            **scenario_lib.row_metadata("read-write", cfg, phase),
            "status": "failed",
            "error": str(error),
        }
        for i, (phase, command, clients) in enumerate(sides)
    ]


def run(cfg, ctx):
    """Prepare the keyspace, measure the configured sides and return one row per side."""
    ctx.fresh()
    seed = random.randint(0, 1000000)
    loaded = _populate(cfg, ctx, seed)
    sides = _sides(cfg)
    mixed = len(sides) == 2
    phase, command, clients = ("mixed", "mixed", cfg["clients"]) if mixed else sides[0]
    sample = ctx.processor.build_base_metadata(**_metadata(cfg, command, clients))
    sample.update(scenario_lib.row_metadata("read-write", cfg, phase))
    with ctx.sampling(sample):
        if mixed:
            outputs = _run_pair(
                ctx,
                [
                    _argv(cfg, ctx, cmd, n, cpus=ctx.process_cpus(i))
                    for i, (_, cmd, n) in enumerate(sides)
                ],
            )
        else:
            outputs = [ctx.run_benchmark(_argv(cfg, ctx, command, clients, seed=seed))]

    rows = []
    for i, ((phase, command, clients), stdout) in enumerate(zip(sides, outputs)):
        custom = " " in command
        row = (
            parse_csv_row(stdout)
            if mixed or custom
            else parse_csv_row_for_test(stdout, command)
        )
        if not row:
            raise RuntimeError(f"No CSV result for {command}")
        label = command if custom or mixed else row["test"]
        metrics = ctx.processor.create_metrics(row, **_metadata(cfg, label, clients))
        if metrics is None:
            raise RuntimeError(f"No metrics for {command}")
        rows.append(
            {
                **metrics,
                **_side_cpus(ctx, sides, i),
                **scenario_lib.row_metadata("read-write", cfg, phase),
                **loaded,
                "status": "success",
            }
        )
    return rows
