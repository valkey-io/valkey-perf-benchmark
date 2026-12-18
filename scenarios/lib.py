"""Resolve --scenarios to checked configs in the order they will run.

Each config defines one cell that its scenario measures with run(cfg, ctx).
benchmark.py --v2 orchestrates setup, scenario calls and result writing.
"""

import argparse
import copy
import importlib.util
import json
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from valkey_server import FRAMEWORK_SERVER_FLAGS

ROOT = Path(__file__).resolve().parent
NAME = re.compile(r"^[a-z0-9][a-z0-9-]*$")

# Fields a config does not take, whatever its scenario, and why. check() refuses each with that message, so a
# config written for groups or with a description is told what a config is, not only that the field is unknown.
ONE_CELL = {
    "groups": "a config is one cell, so it has no groups: its top-level fields are the cell's fields",
    "cells": "a config is one cell, so it has no list of cells: its top-level fields are the cell's fields",
    "description": "a config has no description: the cell is its fields",
}
# A set selects configs and nothing else.
SET_FIELDS = {"description", "configs"}
# One --scenarios entry: "<scenario>", "<scenario>/<config>" or "<scenario>/<set>".
Selected = str


def scenario_names() -> List[str]:
    return sorted(p.parent.name for p in ROOT.glob("*/run.py"))


_RUNNERS: Dict[str, Any] = {}


def runner(scenario: str):
    """The scenario's run.py as a module (loaded once)."""
    if scenario in _RUNNERS:
        return _RUNNERS[scenario]
    path = ROOT / scenario / "run.py"
    if not NAME.match(scenario) or not path.is_file():
        raise ValueError(
            f"unknown scenario {scenario!r}; scenarios: {', '.join(scenario_names())}"
        )
    spec = importlib.util.spec_from_file_location(
        f"scenario_{scenario.replace('-', '_')}", path
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    _RUNNERS[scenario] = mod
    return mod


def _positive_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and v > 0


# Cell field (a name in a scenario's IDENTITY) -> the server settings that would set or override it.
# server_configs refuses each of them in every scenario whose IDENTITY has the field, naming the config field to
# set instead, so a cell never runs a value its fields don't say. Every IDENTITY name of every scenario is here,
# and a field no server setting can change says why.
CELL_SERVER_KEYS: Dict[str, Tuple[str, ...]] = {
    # The server runs this many io threads, and a server setting would override the cell's (an unset
    # io_threads is 1).
    "io-threads": ("io-threads",),
    # The framework switches TLS with these: a TLS listener on the run's port with the test certificates and
    # the plain listener off (--port 0), or the plain listener alone.
    "tls_mode": (
        "tls-port",
        "port",
        "tls-cert-file",
        "tls-key-file",
        "tls-ca-cert-file",
    ),
    # The framework sets cluster-enabled and each node's nodes file from cluster_mode, and each node's bus port
    # (cluster-port, its port + 10000 when unset) must be its own, so any of them would switch or break it.
    "cluster_mode": ("cluster-enabled", "cluster-port", "cluster-config-file"),
    # valkey-benchmark picks the command, value size, keys, pipeline depth, connections, read share, key
    # distribution and each write's EX expiry, so no server setting changes them. A server setting can only
    # make the run fail (rename-command, maxclients, proto-max-bulk-len) or change how the server holds the
    # same workload (maxmemory and eviction, active expiry), which is how the server is set up. The populate
    # writes the datatype and items per key, and the server only chooses how it encodes them.
    "command": (),
    "datatype": (),
    "items_per_key": (),
    "data_size": (),
    "keyspace": (),
    "pipeline": (),
    "clients": (),
    "read_pct": (),
    "access_pattern": (),
    "ttl": (),
}


CPU_ALLOCATION_FIELDS = ("cores_per_server", "cores_per_client", "servers", "clients")


def _check_run_values(cfg: Dict[str, Any], where: str) -> None:
    """The other run-level fields a runner passes to the run, each checked as the run reads it, so the run
    never refuses or misreads a config this passed. An unset field is the run's default.
    """
    from benchmark import (
        _validate_build_args,
        _validate_cpu_range,
        _validate_per_second_sampling,
    )

    v = cfg.get("test_name")
    if v is not None and not (isinstance(v, str) and v.strip()):
        raise ValueError(f"{where}: test_name must be a non-empty string")
    v = cfg.get("port")
    if v is not None and not (_positive_int(v) and v <= 65535):
        raise ValueError(f"{where}: port must be an integer from 1 to 65535")
    for k in ("benchmark_threads", "duration"):
        if cfg.get(k) is not None and not _positive_int(cfg[k]):
            raise ValueError(f"{where}: {k} must be a positive integer")
    alloc = cfg.get("cpu_allocation")
    if alloc is not None:
        if not isinstance(alloc, dict) or set(alloc) - set(CPU_ALLOCATION_FIELDS):
            raise ValueError(
                f"{where}: cpu_allocation must be an object of "
                f"{', '.join(CPU_ALLOCATION_FIELDS)}"
            )
        for k in CPU_ALLOCATION_FIELDS[:2]:
            if not _positive_int(alloc.get(k)):
                raise ValueError(
                    f"{where}: cpu_allocation.{k} must be a positive integer"
                )
        for k in CPU_ALLOCATION_FIELDS[2:]:
            ranges = alloc.get(k)
            if ranges is not None and not (
                isinstance(ranges, list)
                and ranges
                and all(isinstance(r, str) for r in ranges)
            ):
                raise ValueError(
                    f"{where}: cpu_allocation.{k} must be a non-empty list of CPU ranges"
                )
            for r in ranges or []:
                _checked(_validate_cpu_range, r, f"cpu_allocation.{k}", where)
    for k in ("server_cpu_range", "client_cpu_range"):
        if cfg.get(k) is not None:
            _checked(_validate_cpu_range, cfg[k], k, where)
    if cfg.get("build_args") is not None:
        _checked(_validate_build_args, cfg["build_args"], None, where)
    if cfg.get("per_second_sampling") is not None:
        _checked(_validate_per_second_sampling, cfg["per_second_sampling"], None, where)


def _checked(validate, value, name: Optional[str], where: str) -> None:
    """benchmark.py's own check of a run-level value, with its message naming the config."""
    try:
        validate(value) if name is None else validate(value, name)
    except ValueError as error:
        raise ValueError(f"{where}: {error}") from None


def check_run_fields(
    cfg: Dict[str, Any], where: str, identity: Tuple[str, ...]
) -> None:
    """The run-level fields every scenario passes to the run and reads into its cells, checked the same way
    in each runner's check(): a value the run would read differently from the cell, or sweep as nothing, is
    refused. An unset field is the run's default and is not checked. ``identity`` is the scenario's IDENTITY,
    and a server setting in CELL_SERVER_KEYS for one of its fields is refused."""
    io_threads = cfg.get("io_threads")
    if io_threads is not None and not (
        _positive_int(io_threads)
        or (
            isinstance(io_threads, list)
            and io_threads
            and all(_positive_int(v) for v in io_threads)
        )
    ):
        raise ValueError(
            f"{where}: io_threads must be a positive integer or a non-empty list of them"
        )
    tls_mode = cfg.get("tls_mode")
    if tls_mode is not None and not isinstance(tls_mode, bool):
        raise ValueError(f"{where}: tls_mode must be true or false")
    cluster_mode = cfg.get("cluster_mode")
    # Cluster mode is part of a cell, so a list of them would be a cell per value.
    if isinstance(cluster_mode, list):
        raise ValueError(
            f"{where}: a config is one cell, so cluster_mode is one value, not a list: "
            "each cluster_mode value is its own config"
        )
    if cluster_mode is not None and not isinstance(cluster_mode, bool):
        raise ValueError(f"{where}: cluster_mode must be true or false")
    server_configs = cfg.get("server_configs")
    if server_configs is not None and not isinstance(server_configs, dict):
        raise ValueError(f"{where}: server_configs must be an object")
    for key, value in (server_configs or {}).items():
        if isinstance(value, bool) or not isinstance(value, (str, int, float)):
            raise ValueError(
                f"{where}: server_configs.{key} must be a string or a number"
            )
    _check_run_values(cfg, where)
    # Server setting names are case-insensitive. A cell field's config field is its name with underscores.
    refused = {
        key: field.replace("-", "_")
        for field in identity
        for key in CELL_SERVER_KEYS[field]
    }
    for key in server_configs or {}:
        field = refused.get(str(key).lower())
        if field:
            raise ValueError(f"{where}: server_configs.{key}: set {field} instead")
        reason = FRAMEWORK_SERVER_FLAGS.get(key.lower())
        if reason:
            raise ValueError(
                f"{where}: server_configs: '{key}' is managed by the framework ({reason}) and cannot be set here"
            )


def check_one_cell(cfg: Dict[str, Any], where: str) -> None:
    """Every runner's check() refuses groups, a list of cells and a description: a config is one cell."""
    for k in sorted(set(cfg) & set(ONE_CELL)):
        raise ValueError(f"{where}: {ONE_CELL[k]}")


def config_names(scenario: str) -> List[str]:
    return sorted(p.stem for p in (ROOT / scenario / "configs").glob("*.json"))


def set_names(scenario: str) -> List[str]:
    return sorted(p.stem for p in (ROOT / scenario / "sets").glob("*.json"))


def _read_json(path: Path, where: str) -> Any:
    """A scenario config or set file's JSON. A syntax error names the file as ``where``."""
    try:
        return json.loads(path.read_text())
    except (ValueError, OSError) as error:
        raise ValueError(f"{where}: {error}") from None


def _check_null_fields(fields, where, prefix=""):
    """Reject null config fields and name nested fields by their dotted path."""
    for key, value in fields.items():
        name = f"{prefix}{key}"
        if value is None:
            raise ValueError(
                f"{where}: {name} is null; leave the field out to use its default"
            )
        if isinstance(value, dict):
            _check_null_fields(value, where, f"{name}.")


def load(scenario: str, name: str) -> Dict[str, Any]:
    """A config over its runner's DEFAULTS, checked, with ``name`` added."""
    from benchmark import validate_cpu_allocation

    mod = runner(scenario)
    path = ROOT / scenario / "configs" / f"{name}.json"
    if not NAME.match(name) or not path.is_file():
        raise ValueError(
            f"{scenario} has no config {name!r}; configs: {', '.join(config_names(scenario))}"
        )
    doc = _read_json(path, f"{scenario}/{name}")
    if not isinstance(doc, dict):
        raise ValueError(f"{scenario}/{name}: a config is a JSON object")
    # groups, cells and description reach check(), which says why a config has none.
    unknown = set(doc) - set(mod.DEFAULTS) - set(mod.FIELDS) - set(ONE_CELL)
    if unknown:
        raise ValueError(
            f"{scenario}/{name}: unknown fields {', '.join(sorted(unknown))}"
        )
    _check_null_fields(doc, f"{scenario}/{name}")
    cfg = copy.deepcopy(mod.DEFAULTS)
    cfg.update(copy.deepcopy(doc))
    cfg["name"] = name
    _lower_server_configs(cfg, f"{scenario}/{name}")
    mod.check(cfg, f"{scenario}/{name}")
    _checked(validate_cpu_allocation, cfg, None, f"{scenario}/{name}")
    _check_cpu_overlap(mod, cfg, f"{scenario}/{name}")
    return cfg


def _lower_server_configs(cfg: Dict[str, Any], where: str) -> None:
    """Server setting names are case-insensitive, and the launcher matches its defaults by the lowercase name,
    so server_configs keys are lowercased and a name given twice is refused."""
    settings = cfg.get("server_configs")
    if not isinstance(settings, dict):
        return
    lowered: Dict[str, Any] = {}
    for key, value in settings.items():
        if key.lower() in lowered:
            raise ValueError(
                f"{where}: server_configs sets {key.lower()} twice; server setting names are "
                "case-insensitive"
            )
        lowered[key.lower()] = value
    cfg["server_configs"] = lowered


def _check_cpu_overlap(mod, cfg: Dict[str, Any], where: str) -> None:
    """Refuse a cpu_allocation whose server and client ranges, as the run derives them, share a CPU."""
    from utils.cpu_utils import calculate_server_cpu_ranges, parse_core_range

    servers = calculate_server_cpu_ranges(cfg) or []
    clients = client_cpu_ranges(mod, cfg) or []
    shared = {c for r in servers for c in parse_core_range(r)} & {
        c for r in clients for c in parse_core_range(r)
    }
    if shared:
        raise ValueError(
            f"{where}: cpu_allocation puts the server on {', '.join(servers)} and the clients on "
            f"{', '.join(clients)}, which share CPUs {', '.join(map(str, sorted(shared)))}"
        )


def load_set(scenario: str, name: str) -> Dict[str, Any]:
    """A set: the scenario's configs to run, in order. It selects and nothing else."""
    path = ROOT / scenario / "sets" / f"{name}.json"
    if not NAME.match(name) or not path.is_file():
        raise ValueError(
            f"{scenario} has no set {name!r}; sets: {', '.join(set_names(scenario)) or 'none'}"
        )
    doc = _read_json(path, f"{scenario}/{name}")
    if not isinstance(doc, dict):
        raise ValueError(f"{scenario}/sets/{name}: a set is a JSON object")
    unknown = set(doc) - SET_FIELDS
    if unknown:
        raise ValueError(
            f"{scenario}/sets/{name}: a set is {{{', '.join(sorted(SET_FIELDS))}}}, "
            f"so it cannot set {', '.join(sorted(unknown))}"
        )
    if not isinstance(doc.get("configs"), list) or not doc["configs"]:
        raise ValueError(f"{scenario}/sets/{name}: 'configs' must be a non-empty list")
    known = config_names(scenario)
    for i, entry in enumerate(doc["configs"]):
        if not isinstance(entry, str) or entry not in known:
            raise ValueError(
                f"{scenario}/sets/{name}: 'configs[{i}]' is {entry!r}, and a set names "
                f"its scenario's configs; configs: {', '.join(config_names(scenario))}"
            )
    return dict(doc, name=name)


SCENARIOS_HELP = (
    "What to run, comma-separated and run in the order given: <scenario> (all its configs), "
    "<scenario>/<config> (scenarios/<scenario>/configs/<config>.json) or <scenario>/<set> "
    "(scenarios/<scenario>/sets/<set>.json, its configs in its order). A config and a set of "
    "one scenario never share a name."
)


def add_select_args(parser: argparse.ArgumentParser) -> None:
    """--scenarios: the scenarios, scenario configs and sets to run."""
    parser.add_argument(
        "--scenarios",
        default=None,
        metavar="SCENARIO[/CONFIG|/SET][,...]",
        help=SCENARIOS_HELP,
    )


def selected(args: argparse.Namespace) -> List[Selected]:
    """What --scenarios says to run, entry by entry in the order given. Empty when it was not given, so the
    caller runs its own default."""
    value = getattr(args, "scenarios", None)
    chosen: List[Selected] = []
    if value is not None:
        if not value.strip():
            raise ValueError(
                "--scenarios names what to run, so it takes no empty value"
            )
        chosen = [v.strip() for v in value.split(",")]
        if not all(chosen):
            raise ValueError(
                "--scenarios takes a comma-separated list with no empty entry"
            )
    return chosen


def resolve(entry: str) -> List[Tuple[str, str]]:
    """The (scenario, config) pairs one --scenarios entry names, in run order. A scenario's configs and sets
    never share a name (a name in both is refused here, and the tests hold the shipped ones to it), so
    <scenario>/<name> always means one thing."""
    scenario, sep, name = entry.partition("/")
    runner(scenario)  # an unknown scenario is named as one, whatever follows it
    if not sep:
        return [(scenario, c) for c in config_names(scenario)]
    is_config = (
        NAME.match(name) and (ROOT / scenario / "configs" / f"{name}.json").is_file()
    )
    is_set = NAME.match(name) and (ROOT / scenario / "sets" / f"{name}.json").is_file()
    if is_config and is_set:
        raise ValueError(
            f"{scenario}/{name} is both a config and a set; a scenario's configs and sets "
            "cannot share a name, so rename one"
        )
    if is_set:
        return [(scenario, c) for c in load_set(scenario, name)["configs"]]
    if is_config:
        return [(scenario, name)]
    raise ValueError(
        f"{scenario} has no config or set {name!r}; configs: "
        f"{', '.join(config_names(scenario))}; sets: {', '.join(set_names(scenario)) or 'none'}"
    )


def configs_of(selection: List[Selected]) -> List[Tuple[str, str]]:
    """The (scenario, config) pairs a selection names, in run order."""
    return [pair for entry in selection for pair in resolve(entry)]


def client_cpu_ranges(mod, cfg: Dict[str, Any]) -> Optional[List[str]]:
    """A config's client CPU ranges from its cpu_allocation (None without one), one for each valkey-benchmark
    process its run starts at once (``client_processes``, 1 when the scenario has none), as main sizes the
    client pool for a mixed step."""
    from utils.cpu_utils import calculate_and_validate_cpu_ranges

    processes = getattr(mod, "client_processes", lambda cfg: 1)(cfg)
    return calculate_and_validate_cpu_ranges(
        cfg, "clients", "cores_per_client", use_offset=True, units_floor=processes
    )


def row_metadata(scenario, cfg, phase, test_id=None):
    """Collect the scenario, phase, cell fields and server settings for a result row. test_id is the scenario
    unless the scenario gives its own: comparisons key rows by test_id and every field but the command label,
    so a scenario whose cells differ only in their command gives each command its own test_id.
    """
    return {
        "test_id": test_id or scenario,
        "scenario": scenario,
        "test_phase": phase,
        **runner(scenario).row_fields(cfg),
        "server_configs": copy.deepcopy(cfg.get("server_configs") or {}),
    }


def cells(selection: List[Selected]) -> List[Dict[str, Any]]:
    """List each selected config and its checked cell fields in run order."""
    out = []
    for scenario, name in configs_of(selection):
        mod = runner(scenario)
        cfg = load(scenario, name)
        for cell in mod.cells(cfg):
            for field in mod.IDENTITY:
                if isinstance(cell["cell"][field], list):
                    raise ValueError(
                        f"{scenario}/{name}: a config is one cell, so {field} is one value, "
                        "not a list"
                    )
            out.append(
                {
                    "scenario": scenario,
                    "config": name,
                    "cell": {f: cell["cell"][f] for f in mod.IDENTITY},
                }
            )
    return out


def main(argv: Optional[List[str]] = None) -> int:
    """python -m scenarios.lib list: every scenario and its configs and sets.
    python -m scenarios.lib cells --scenarios <selection>: the cells a selection runs, as JSON.
    """
    p = argparse.ArgumentParser(prog="python -m scenarios.lib")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list", help="print every scenario's configs and sets")
    add_select_args(sub.add_parser("cells", help="print a selection's cells as JSON"))
    args = p.parse_args(argv)
    if args.cmd == "list":
        for s in scenario_names():
            sets = " ".join(set_names(s))
            print(f"{s}: {' '.join(config_names(s))}{' sets: ' + sets if sets else ''}")
        return 0
    try:
        selection = selected(args)
        if not selection:
            raise ValueError("cells prints what --scenarios selects, so it needs it")
        found = cells(selection)
    except (OSError, ValueError) as error:
        # A config that cannot be read or found is the user's to fix: one line and exit 2, as benchmark.py --v2.
        print("ERROR:", " ".join(str(error).splitlines()), file=sys.stderr)
        return 2
    print(json.dumps(found, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
