"""Load scenario configs and compile them into the run configs benchmark.py runs.

A scenario is one runner, scenarios/<name>/run.py, and its configs, scenarios/<name>/configs/<config>.json. A
config says how to run the scenario; its runner checks it (``check(cfg, where)``) and compiles it into test groups
(``vpb_groups(cfg)``) and run-level fields (``vpb_settings(cfg)``); a runner without ``vpb_groups`` gives a run config
benchmark.py compiles itself (a ``set_matrix`` block). A set, scenarios/<name>/sets/<set>.json, lists
configs to run together in order, and its other fields are run-level fields of every config it runs.
"""

import argparse
import copy
import importlib.util
import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parent
NAME = re.compile(r"^[a-z0-9][a-z0-9-]*$")

# Fields every config takes, whatever its scenario.
COMMON_FIELDS = {"description"}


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


def config_names(scenario: str) -> List[str]:
    return sorted(p.stem for p in (ROOT / scenario / "configs").glob("*.json"))


def set_names(scenario: str) -> List[str]:
    return sorted(p.stem for p in (ROOT / scenario / "sets").glob("*.json"))


def load(scenario: str, name: str) -> Dict[str, Any]:
    """A config over its runner's DEFAULTS, checked, with ``name`` added."""
    mod = runner(scenario)
    path = ROOT / scenario / "configs" / f"{name}.json"
    if not NAME.match(name) or not path.is_file():
        raise ValueError(
            f"{scenario} has no config {name!r}; configs: {', '.join(config_names(scenario))}"
        )
    doc = json.loads(path.read_text())
    if not isinstance(doc, dict):
        raise ValueError(f"{scenario}/{name}: a config is a JSON object")
    unknown = set(doc) - set(mod.DEFAULTS) - set(mod.FIELDS) - COMMON_FIELDS
    if unknown:
        raise ValueError(
            f"{scenario}/{name}: unknown fields {', '.join(sorted(unknown))}"
        )
    cfg = copy.deepcopy(mod.DEFAULTS)
    cfg.update(copy.deepcopy(doc))
    cfg["name"] = name
    mod.check(cfg, f"{scenario}/{name}")
    return cfg


def load_set(scenario: str, name: str) -> Dict[str, Any]:
    """A named list of the scenario's configs: ``configs`` in run order, and run-level fields."""
    path = ROOT / scenario / "sets" / f"{name}.json"
    if not NAME.match(name) or not path.is_file():
        raise ValueError(
            f"{scenario} has no set {name!r}; sets: {', '.join(set_names(scenario)) or 'none'}"
        )
    doc = json.loads(path.read_text())
    if not isinstance(doc.get("configs"), list) or not doc["configs"]:
        raise ValueError(f"{scenario}/sets/{name}: 'configs' must be a non-empty list")
    return dict(doc, name=name)


def config_list(scenario: str, spec: str) -> Tuple[List[str], Optional[Dict[str, Any]]]:
    """The config names of a --config value (comma-separated names, @<set> for a set's configs in its order),
    and the set when the value is one set alone."""
    names: List[str] = []
    one_set = None
    parts = [p.strip() for p in spec.split(",") if p.strip()]
    if not parts:
        raise ValueError(f"--config {spec!r} names no config")
    for part in parts:
        if part.startswith("@"):
            s = load_set(scenario, part[1:])
            names += s["configs"]
            one_set = s if len(parts) == 1 else None
        else:
            names.append(part)
    if len(set(names)) != len(names):
        raise ValueError(f"--config {spec!r} names a config twice")
    return names, one_set


def deep_merge(base: Any, override: Any) -> Any:
    """Merge ``override`` into ``base``: objects key by key, null deletes."""
    if not isinstance(base, dict) or not isinstance(override, dict):
        return copy.deepcopy(override)
    out = copy.deepcopy(base)
    for key, value in override.items():
        if value is None:
            out.pop(key, None)
        else:
            out[key] = deep_merge(out.get(key), value)
    return out


def vpb_config(scenario: str, cfg: Dict[str, Any]) -> Dict[str, Any]:
    """The run config benchmark.py runs for one config: the runner's test groups and run-level fields."""
    mod = runner(scenario)
    out: Dict[str, Any] = {}
    if hasattr(mod, "vpb_groups"):
        out["test_groups"] = mod.vpb_groups(cfg)
    for k, v in (mod.vpb_settings(cfg) or {}).items():
        if v is not None:
            out[k] = v
    return out


def compile_configs(
    scenario: str, spec: str, overrides: Optional[Dict[str, Any]] = None
) -> List[Dict[str, Any]]:
    """The run configs of a --config value, in order. ``overrides`` is merged into every config before it
    compiles; a set's run-level fields go on every config it runs."""
    names, one_set = config_list(scenario, spec)
    out = []
    for name in names:
        cfg = load(scenario, name)
        if overrides:
            cfg = deep_merge(cfg, overrides)
            runner(scenario).check(cfg, f"{scenario}/{name}")
        run = vpb_config(scenario, cfg)
        if one_set:
            run.update(
                {
                    k: copy.deepcopy(v)
                    for k, v in one_set.items()
                    if k not in ("configs", "description", "name")
                }
            )
        out.append(run)
    return out


def run_configs(spec: str) -> List[Dict[str, Any]]:
    """The run configs of a --config value: ``<scenario>/<config>`` or ``<scenario>/@<set>`` compiled, or a
    ``.json`` file of run configs (one object or a list) read as it is."""
    if spec.endswith(".json"):
        with open(spec) as f:
            doc = json.load(f)
        return doc if isinstance(doc, list) else [doc]
    scenario, sep, configs = spec.partition("/")
    if not sep or not configs:
        raise ValueError(
            f"--config {spec!r}: want <scenario>/<config>, <scenario>/@<set> or a .json file"
        )
    return compile_configs(scenario, configs)


def source_configs(spec: str) -> List[Dict[str, Any]]:
    """The run configs of a --config value as a config file would hold them: test groups that benchmark.py
    compiles itself (from ``commands`` or ``set_matrix``) left out. Commit tracking stores these. A .json file is
    read as it is, one object or a list."""
    if spec.endswith(".json"):
        with open(spec) as f:
            return json.load(f)
    out = []
    for cfg in run_configs(spec):
        if "commands" in cfg or "set_matrix" in cfg:
            cfg = {k: v for k, v in cfg.items() if k != "test_groups"}
        out.append(cfg)
    return out


def results_name(spec: str) -> str:
    """The name a module run's rows are stored under (config_name): a scenario config's ``config_name`` field
    (the name its module dashboard series already use), else the --config value's last part.
    """
    scenario, sep, name = spec.partition("/")
    if not spec.endswith(".json") and sep and NAME.match(name):
        named = load(scenario, name).get("config_name")
        if named:
            return named
    return Path(spec).name


def main(argv: Optional[List[str]] = None) -> int:
    """python -m scenarios.lib list: every scenario and its configs and sets.
    python -m scenarios.lib cells --scenario S --config C: the scenarios a --config value runs, as JSON.
    """
    p = argparse.ArgumentParser(prog="python -m scenarios.lib")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list", help="print every scenario's configs and sets")
    c = sub.add_parser("cells", help="print a --config value's scenarios as JSON")
    c.add_argument("--scenario", required=True)
    c.add_argument("--config", required=True)
    args = p.parse_args(argv)
    if args.cmd == "list":
        for s in scenario_names():
            sets = " ".join(f"@{n}" for n in set_names(s))
            print(f"{s}: {' '.join(config_names(s))}{' ' + sets if sets else ''}")
        return 0
    print(json.dumps(cells(args.scenario, args.config), indent=1))
    return 0


def cells(scenario: str, spec: str) -> List[Dict[str, Any]]:
    """Every scenario a --config value runs, in run order: its config, group and id."""
    from benchmark import validate_config

    names, _ = config_list(scenario, spec)
    out = []
    for name, run in zip(names, compile_configs(scenario, spec)):
        validate_config(run)
        out += [
            {"config": name, "group": g.get("group"), "id": s.get("id")}
            for g in run["test_groups"]
            for s in g["scenarios"]
        ]
    return out


if __name__ == "__main__":
    raise SystemExit(main())
