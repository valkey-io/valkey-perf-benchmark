"""commands: one valkey-benchmark test (-t) at a time over a fresh keyspace, for every combination of the config's
lists.

For every requests x keyspacelen x data_sizes x pipelines x clients x commands combination, in that order, the
server is restarted, a read command's keyspace is populated with its write command (GET with SET, LPOP with
LPUSH, ...), and the test runs for ``duration`` seconds (or ``requests`` requests) after ``warmup`` seconds of
inline warm-up. Every combination is one group of one scenario, named after its command, and the combinations
share one seed. ``io_threads`` (one value or a list), ``cluster_mode`` (a list runs each), ``tls_mode`` and
``server_configs`` (server settings such as ``maxmemory``) are run-level.
"""

from typing import Any, Dict, List

from valkey_benchmark import (
    ORIGIN_FIELD,
    ORIGIN_SIMPLE,
    READ_COMMANDS,
    READ_POPULATE_MAP,
    WRITE_COMMANDS,
)

DEFAULTS: Dict[str, Any] = {}
REQUIRED = (
    "keyspacelen",
    "data_sizes",
    "pipelines",
    "clients",
    "commands",
    "cluster_mode",
    "tls_mode",
    "warmup",
)
# config field -> the run-level field of the compiled config
RUN_FIELDS = {
    "io_threads": "io-threads",
    "benchmark_threads": "benchmark-threads",
    "server_cpu_range": "server_cpu_range",
    "client_cpu_range": "client_cpu_range",
    "server_configs": "custom-server-configs",
}
FIELDS = set(REQUIRED) | {"requests", "duration"} | set(RUN_FIELDS)


def _positive_ints(cfg, name):
    v = cfg[name]
    if (
        not isinstance(v, list)
        or not v
        or not all(isinstance(x, int) and not isinstance(x, bool) and x > 0 for x in v)
    ):
        raise ValueError(f"'{name}' must be a non-empty list of positive integers")


def check(cfg: Dict[str, Any], where: str) -> None:
    for k in REQUIRED:
        if k not in cfg:
            raise ValueError(f"{where}: missing required key: {k}")
    has_requests = cfg.get("requests") is not None
    has_duration = cfg.get("duration") is not None
    if has_requests == has_duration:
        raise ValueError(f"{where}: give exactly one of 'requests' and 'duration'")
    for k in ("keyspacelen", "data_sizes", "pipelines", "clients") + (
        ("requests",) if has_requests else ()
    ):
        _positive_ints(cfg, k)
    if not isinstance(cfg["warmup"], int) or cfg["warmup"] < 0:
        raise ValueError(f"{where}: 'warmup' must be a non-negative integer")
    if (
        not isinstance(cfg["commands"], list)
        or not cfg["commands"]
        or not all(isinstance(x, str) and x.strip() for x in cfg["commands"])
    ):
        raise ValueError(
            f"{where}: 'commands' must be a non-empty list of non-empty strings"
        )


def vpb_settings(cfg: Dict[str, Any]) -> Dict[str, Any]:
    """The run-level fields, as the continuous benchmark's family (no test_name) and the lists it crossed."""
    out: Dict[str, Any] = {
        "test_name": None,
        "port": None,
        "custom-server-configs": None,
        "per_second_sampling": None,
        "io-threads": None,
    }
    for k in ("requests", "duration") + REQUIRED:
        if cfg.get(k) is not None:
            out[k] = cfg[k]
    for k, name in RUN_FIELDS.items():
        if cfg.get(k) is not None:
            out[name] = cfg[k]
    return out


def vpb_groups(cfg: Dict[str, Any]) -> List[Dict[str, Any]]:
    """One single-scenario group per combination, in the order the lists cross."""
    from itertools import product
    import logging

    requests_list = cfg["requests"] if cfg.get("requests") is not None else [None]
    groups = []
    for requests, keyspacelen, data_size, pipeline, clients, command in product(
        requests_list,
        cfg["keyspacelen"],
        cfg["data_sizes"],
        cfg["pipelines"],
        cfg["clients"],
        cfg["commands"],
    ):
        if command not in READ_COMMANDS + WRITE_COMMANDS:
            logging.warning(f"Unsupported command: {command}, skipping.")
            continue
        scenario = {
            ORIGIN_FIELD: ORIGIN_SIMPLE,
            "id": command,
            "test": command,
            "data_size": data_size,
            "pipeline": pipeline,
            "clients": clients,
            "keyspacelen": keyspacelen,
            "warmup_inline": cfg["warmup"],
            "restart_before": True,
        }
        if cfg.get("duration") is not None:
            scenario["duration"] = cfg["duration"]
        else:
            scenario["requests"] = requests
        if command in READ_COMMANDS:
            scenario["populate_with"] = READ_POPULATE_MAP[command]
        groups.append({"group": len(groups) + 1, "scenarios": [scenario]})
    return groups
