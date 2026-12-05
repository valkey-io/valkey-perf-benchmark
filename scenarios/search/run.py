"""search: valkey-search indexes, loaded from a dataset and then queried.

A config is a list of ``phases``, run in order. A phase builds one index and its documents with its ``load`` steps
(write scenarios: ``setup_commands`` such as FT.CREATE, ``flush_before``, the dataset and ``maxdocs``), then runs its
``queries`` (read and mixed scenarios: FT.SEARCH and the like over a query dataset, ``clients``, ``duration``,
``warmup`` and ``options`` variants). Every phase is one test group, numbered in order, and every step one scenario
with the fields VPB's runner takes. The run-level fields (modules, cluster mode and nodes, CPU allocation,
io-threads, config sets, profiling sets, monitoring, the datasets and queries ``scripts/setup_datasets.py``
generates) apply to every phase.
"""

from typing import Any, Dict, List

RUN_FIELDS = {
    "test_name": "test_name",
    "seed": "seed",
    "socket_timeout": "socket_timeout",
    "dataset_generation": "dataset_generation",
    "query_generation": "query_generation",
    "port": "port",
    "cluster_mode": "cluster_mode",
    "cluster_nodes": "cluster_nodes",
    "cluster_ports": "cluster_ports",
    "cpu_allocation": "cpu_allocation",
    "bind_ip": "bind_ip",
    "tls_mode": "tls_mode",
    "io_threads": "io-threads",
    "modules": "modules",
    "config_sets": "config_sets",
    "monitoring": "monitoring",
    "profiling_sets": "profiling_sets",
}
DEFAULTS: Dict[str, Any] = {}
# config_name: the name module runs store their rows under, kept from the config file this config was
FIELDS = set(RUN_FIELDS) | {"phases", "config_name"}
PHASE_KEYS = {"description", "load", "queries"}


def check(cfg: Dict[str, Any], where: str) -> None:
    phases = cfg.get("phases")
    if not isinstance(phases, list) or not phases:
        raise ValueError(f"{where}: phases must be a non-empty list")
    for i, ph in enumerate(phases):
        unknown = set(ph) - PHASE_KEYS
        if unknown:
            raise ValueError(
                f"{where}: phase {i + 1} has unknown keys {sorted(unknown)}"
            )
        if not ph.get("load"):
            raise ValueError(f"{where}: phase {i + 1} has no load steps")
        for step in ph["load"]:
            if step.get("type") != "write":
                raise ValueError(
                    f"{where}: phase {i + 1} load step {step.get('id')} is not a write"
                )
        for step in ph.get("queries", []):
            if step.get("type") not in ("read", "mixed"):
                raise ValueError(
                    f"{where}: phase {i + 1} query {step.get('id')} is not a read or mixed step"
                )


def vpb_settings(cfg: Dict[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {
        "custom-server-configs": None,
        "per_second_sampling": None,
        "io-threads": None,
    }
    for k, name in RUN_FIELDS.items():
        if k in cfg:
            out[name] = cfg[k]
    return out


def vpb_groups(cfg: Dict[str, Any]) -> List[Dict[str, Any]]:
    return [
        {
            "group": i + 1,
            "description": ph.get("description"),
            "scenarios": list(ph["load"]) + list(ph.get("queries", [])),
        }
        for i, ph in enumerate(cfg["phases"])
    ]
