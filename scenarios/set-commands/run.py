"""set-commands: set commands over set shapes and TTL mixes.

A config names set shapes (size, encoding, member size, number of sets), TTL mixes and command templates. Every
shape x TTL mix is one test group, and every command x pipeline in it one scenario with its own ``preload``, so
the runner, the filters (``--groups``, ``--scenarios``) and the result rows work as for any scenario. ``run_shapes``,
``run_ttl_mixes`` and ``run_commands`` keep some of them (``--overrides '{"run_commands": [...]}'``).

Placeholders in a command template:

- ``{key}``, ``{key2}``: the first set of keyspace A and B; ``{dest}``: a
  destination key for the *STORE commands.
- ``{rand_key}``: a random set of the population (layout ``population``).
- ``{member}``: a random existing (live) member; ``{toggle}``: a random
  toggled member; ``{new_member}``: a random member the sets do not hold;
  ``{expired_member}``: a random expired member (layout ``expired``).
- ``{ttl}``, ``{ttl_ms}``: ``ttl_seconds`` in seconds and milliseconds;
  ``{ttl_at}``, ``{ttl_at_ms}``: that far in the future as a Unix time.

valkey-benchmark draws every ``__rand_int__`` from one ``-r`` range, so each
layout fixes which placeholders a template may use and what ``-r`` is.

A TTL mix with ``expired: true`` leaves that many members expired but still
stored when the run starts: each set holds a live group and an expired group,
interleaved, and the preload turns active expiry off and expires the second
group (see preload.py). ``count``/``fraction`` then size the expired group and
``live`` leaves that many members live. Only commands marked ``on_expired`` run
in such a mix, and commands marked ``expired_only`` run only there; layouts
``toggle`` and ``two_toggle`` are not available in it. Reads in PR #4959 skip
expired members without reclaiming them, and the runner fails a scenario whose
run reclaimed any, so the expired fraction is the same for the whole run.
"""

import copy
import time
from typing import Any, Dict, List

# Layout -> (placeholders the template may use, what -r counts).
LAYOUTS = {
    # One set; reads and writes address its members.
    "one": ({"key", "member"}, "members"),
    # Two sets of equal size; B's members start halfway through A's, so the
    # sets overlap by half.
    "overlap": ({"key", "key2", "dest", "member"}, "members"),
    # One set of members - toggles fixed members plus `toggles` members that
    # the command removes and re-adds (or changes), so the set never holds
    # more than `members`.
    "toggle": ({"key", "toggle"}, "toggles"),
    # Sets A and B of members - toggles fixed members each; the `toggles`
    # toggled members start in A and move between the two.
    "two_toggle": ({"key", "key2", "toggle"}, "toggles"),
    # `population` sets, addressed at random. -r is the population, so a
    # random member is drawn from that range and only {new_member} fits.
    # shortcut: in an expired mix SPOP pops only live members, so the expired
    # fraction rises by up to pops / (population x live) during a run; a
    # pop+refill pair would hold it fixed if that drift matters.
    "population": ({"rand_key", "new_member"}, "population"),
    # One set, in an expired mix; the command addresses its expired members.
    "expired": ({"key", "expired_member"}, "expired"),
}

TIME_PLACEHOLDERS = {"ttl", "ttl_ms", "ttl_at", "ttl_at_ms"}

# Member prefixes per role. String members are the letter padded with "x" to
# member_size; integer members use a digit, so the set can be an intset.
ROLE_LETTERS = {
    "member": "m",
    "toggle": "t",
    "other": "o",
    "new_member": "n",
    "expired": "e",
}
ROLE_DIGITS = {
    "member": "1",
    "toggle": "2",
    "other": "3",
    "new_member": "4",
    "expired": "5",
}

INDEX_DIGITS = 12

SHAPE_KEYS = {
    "members",
    "member_size",
    "integer",
    "encoding",
    "encoding_with_ttl",
    "toggles",
    "population",
    "grow_headroom",
    "only_mixes",
}
MIX_KEYS = {"count", "fraction", "live", "expired", "skip_commands"}
COMMAND_KEYS = {
    "command",
    "writes",
    "layout",
    "requires",
    "toggle_ttl",
    "grows",
    "adds_ttl",
    "on_expired",
    "expired_only",
}
MATRIX_KEYS = {
    "duration",
    "window",
    "clients",
    "pipelines",
    "ttl_seconds",
    "key_prefix",
    "shapes",
    "ttl_mixes",
    "commands",
    "run_shapes",
    "run_ttl_mixes",
    "run_commands",
}


def _member_prefix(shape: Dict[str, Any], role: str) -> str:
    if shape.get("integer"):
        return ROLE_DIGITS[role]
    return ROLE_LETTERS[role].ljust(shape["member_size"] - INDEX_DIGITS, "x")


def _check_shape(name: str, shape: Dict[str, Any]) -> None:
    where = f"set_matrix.shapes.{name}"
    unknown = sorted(set(shape) - SHAPE_KEYS)
    if unknown:
        raise ValueError(f"{where} does not support key(s): {unknown}")
    for key in ("members", "population"):
        value = shape.get(key)
        if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
            raise ValueError(f"{where}.{key} must be a positive integer")
    for key in ("encoding", "encoding_with_ttl"):
        if not isinstance(shape.get(key), str):
            raise ValueError(f"{where}.{key} must name an encoding")
    if shape.get("integer"):
        if shape.get("member_size", INDEX_DIGITS + 1) != INDEX_DIGITS + 1:
            raise ValueError(
                f"{where}: integer members are always {INDEX_DIGITS + 1} digits"
            )
    elif (
        not isinstance(shape.get("member_size"), int)
        or shape["member_size"] <= INDEX_DIGITS
    ):
        raise ValueError(
            f"{where}.member_size must be an integer above {INDEX_DIGITS} "
            "(a prefix plus the 12-digit index valkey-benchmark writes)"
        )
    toggles = shape.get("toggles", 0)
    if not isinstance(toggles, int) or not 0 <= toggles < shape["members"]:
        raise ValueError(f"{where}.toggles must be below members")
    only = shape.get("only_mixes")
    if only is not None and (
        not isinstance(only, list) or not all(isinstance(x, str) for x in only)
    ):
        raise ValueError(f"{where}.only_mixes must be a list of TTL mix names")
    headroom = shape.get("grow_headroom", 0)
    if not isinstance(headroom, int) or not 0 <= headroom < shape["members"]:
        raise ValueError(f"{where}.grow_headroom must be below members")


def _check_mix(name: str, mix: Dict[str, Any]) -> None:
    where = f"set_matrix.ttl_mixes.{name}"
    if not isinstance(mix, dict):
        raise ValueError(f"{where} must be an object")
    unknown = sorted(set(mix) - MIX_KEYS)
    if unknown:
        raise ValueError(f"{where} does not support key(s): {unknown}")
    if sum(k in mix for k in ("count", "fraction", "live")) > 1:
        raise ValueError(f"{where} takes one of 'count', 'fraction' or 'live'")
    if "live" in mix and not mix.get("expired"):
        raise ValueError(f"{where}: 'live' is for expired mixes")
    if mix.get("expired") and not any(k in mix for k in ("count", "fraction", "live")):
        raise ValueError(
            f"{where} is expired, so it needs 'count', 'fraction' or 'live'"
        )


def expired_count(mix: Dict[str, Any], members: int) -> int:
    """Return how many of a set's members an expired mix expires, 1..members-1."""
    if "live" in mix:
        n = members - mix["live"]
    elif "count" in mix:
        n = mix["count"]
    else:
        n = round(members * mix["fraction"])
    return max(1, min(members - 1, n))


def _ttl(mix: Dict[str, Any], seconds: int) -> Dict[str, Any]:
    """Return a preload member-group ttl for a TTL mix, or {} for none."""
    if mix.get("count"):
        return {"seconds": seconds, "count": mix["count"]}
    if mix.get("fraction"):
        return {"seconds": seconds, "fraction": mix["fraction"]}
    return {}


def _group(prefix: str, count: int, start: int = 0, ttl=None) -> Dict[str, Any]:
    group = {"prefix": prefix, "count": count}
    if start:
        group["start"] = start
    if ttl:
        group["ttl"] = ttl
    return group


def _keyspace(prefix: str, sets: int, groups: List[dict], shape: dict) -> dict:
    volatile = any("ttl" in group for group in groups)
    return {
        "type": "set",
        "key_prefix": prefix,
        "sets": sets,
        "encoding": shape["encoding_with_ttl"] if volatile else shape["encoding"],
        "members": groups,
    }


def build_preload(
    layout: str,
    shape: Dict[str, Any],
    ttl: Dict[str, Any],
    command: Dict[str, Any],
    key_prefix: str,
    ttl_seconds: int,
) -> List[Dict[str, Any]]:
    """Return the preload keyspaces for one layout, shape and TTL mix."""
    members, toggles = shape["members"], shape.get("toggles", 0)
    member = _member_prefix(shape, "member")
    a, b = f"{key_prefix}a:", f"{key_prefix}b:"
    toggle_ttl = {"seconds": ttl_seconds} if command.get("toggle_ttl") else None
    if layout == "one":
        return [_keyspace(a, 1, [_group(member, members, ttl=ttl)], shape)]
    if layout == "overlap":
        return [
            _keyspace(a, 1, [_group(member, members, ttl=ttl)], shape),
            _keyspace(
                b, 1, [_group(member, members, start=members // 2, ttl=ttl)], shape
            ),
        ]
    fixed = members - toggles
    toggled = _group(_member_prefix(shape, "toggle"), toggles, ttl=toggle_ttl)
    if layout == "toggle":
        return [_keyspace(a, 1, [_group(member, fixed, ttl=ttl), toggled], shape)]
    if layout == "two_toggle":
        other = _member_prefix(shape, "other")
        return [
            _keyspace(a, 1, [_group(member, fixed, ttl=ttl), toggled], shape),
            _keyspace(b, 1, [_group(other, fixed, ttl=ttl)], shape),
        ]
    count = members - (shape.get("grow_headroom", 0) if command.get("grows") else 0)
    return [_keyspace(a, shape["population"], [_group(member, count, ttl=ttl)], shape)]


def build_expired_preload(
    layout: str,
    shape: Dict[str, Any],
    mix: Dict[str, Any],
    key_prefix: str,
    ttl_seconds: int,
) -> List[Dict[str, Any]]:
    """Return the preload for an expired mix: live and expired groups per set."""
    members = shape["members"]
    expired = expired_count(mix, members)
    live = members - expired
    m, e = _member_prefix(shape, "member"), _member_prefix(shape, "expired")
    gone = {"seconds": ttl_seconds, "expired": True}
    a, b = f"{key_prefix}a:", f"{key_prefix}b:"

    def ks(prefix, sets, live_start=0, expired_start=0):
        groups = [_group(m, live, live_start), _group(e, expired, expired_start, gone)]
        spec = _keyspace(prefix, sets, groups, shape)
        spec["interleave"] = True
        return spec

    if layout in ("one", "expired"):
        return [ks(a, 1)]
    if layout == "overlap":
        return [ks(a, 1), ks(b, 1, live // 2, expired // 2)]
    if layout == "population":
        return [ks(a, shape["population"])]
    raise ValueError(f"layout {layout!r} is not available in an expired mix")


def _placeholders(shape: dict, key_prefix: str, ttl_seconds: int, now: int) -> dict:
    first = "0" * INDEX_DIGITS
    rand = "__rand_int__"
    return {
        "key": f"{key_prefix}a:{first}",
        "key2": f"{key_prefix}b:{first}",
        "dest": f"{key_prefix}dest",
        "rand_key": f"{key_prefix}a:{rand}",
        "member": _member_prefix(shape, "member") + rand,
        "toggle": _member_prefix(shape, "toggle") + rand,
        "new_member": _member_prefix(shape, "new_member") + rand,
        "expired_member": _member_prefix(shape, "expired") + rand,
        "ttl": str(ttl_seconds),
        "ttl_ms": str(ttl_seconds * 1000),
        "ttl_at": str(now + ttl_seconds),
        "ttl_at_ms": str((now + ttl_seconds) * 1000),
    }


def _render(template: str, values: dict, allowed: set, where: str) -> str:
    """Fill a command template, rejecting placeholders its layout does not set."""
    usable = {k: v for k, v in values.items() if k in allowed | TIME_PLACEHOLDERS}
    try:
        return template.format_map(usable)
    except KeyError as e:
        raise ValueError(
            f"{where}: placeholder {{{e.args[0]}}} is not available in this "
            f"layout; it allows {sorted(allowed | TIME_PLACEHOLDERS)}"
        ) from None


def _selected(matrix: dict, section: str, run_key: str) -> List[str]:
    names = list(matrix[section])
    wanted = matrix.get(run_key)
    if wanted is None:
        return names
    missing = [n for n in wanted if n not in matrix[section]]
    if missing:
        raise ValueError(f"set_matrix.{run_key} names unknown {section}: {missing}")
    return [n for n in names if n in wanted]


def compile_set_matrix(matrix: Dict[str, Any], now: int = None) -> List[dict]:
    """Return the test_groups a set_matrix block describes."""
    if not isinstance(matrix, dict):
        raise ValueError("'set_matrix' must be an object")
    unknown = sorted(set(matrix) - MATRIX_KEYS)
    if unknown:
        raise ValueError(f"set_matrix does not support key(s): {unknown}")
    for section in ("shapes", "ttl_mixes", "commands"):
        if not isinstance(matrix.get(section), dict) or not matrix[section]:
            raise ValueError(f"set_matrix.{section} must be a non-empty object")
    now = int(time.time()) if now is None else now
    duration = matrix.get("duration", 16)
    clients = matrix.get("clients", 50)
    pipelines = matrix.get("pipelines", [1])
    ttl_seconds = matrix.get("ttl_seconds", 100000000)
    key_prefix = matrix.get("key_prefix", "set:")

    for name, cmd in matrix["commands"].items():
        unknown = sorted(set(cmd) - COMMAND_KEYS)
        if unknown:
            raise ValueError(f"set_matrix.commands.{name} does not support {unknown}")
        if ("command" in cmd) == ("writes" in cmd):
            raise ValueError(
                f"set_matrix.commands.{name} needs exactly one of 'command' "
                "or 'writes'"
            )
        if cmd.get("layout", "one") not in LAYOUTS:
            raise ValueError(
                f"set_matrix.commands.{name}.layout must be one of {list(LAYOUTS)}"
            )
        if cmd.get("layout") == "expired" and not cmd.get("expired_only"):
            raise ValueError(
                f"set_matrix.commands.{name} uses layout 'expired', so it must "
                "be 'expired_only'"
            )
        if cmd.get("expired_only") and not cmd.get("on_expired"):
            raise ValueError(
                f"set_matrix.commands.{name} is 'expired_only', so it must be "
                "'on_expired' too"
            )

    groups = []
    for shape_name in _selected(matrix, "shapes", "run_shapes"):
        shape = matrix["shapes"][shape_name]
        _check_shape(shape_name, shape)
        values = _placeholders(shape, key_prefix, ttl_seconds, now)
        for mix_name in _selected(matrix, "ttl_mixes", "run_ttl_mixes"):
            if "only_mixes" in shape and mix_name not in shape["only_mixes"]:
                continue
            mix = matrix["ttl_mixes"][mix_name]
            _check_mix(mix_name, mix)
            expired_mix = bool(mix.get("expired"))
            ttl = _ttl(mix, ttl_seconds)
            scenarios = []
            for cmd_name in _selected(matrix, "commands", "run_commands"):
                cmd = matrix["commands"][cmd_name]
                if expired_mix and (
                    not cmd.get("on_expired")
                    or cmd_name in mix.get("skip_commands", [])
                ):
                    continue
                if cmd.get("expired_only") and not expired_mix:
                    continue
                if (
                    cmd.get("adds_ttl")
                    and not ttl
                    and shape["encoding"] != shape["encoding_with_ttl"]
                ):
                    # The first member TTL converts such a set (an intset
                    # becomes a hashtable), so the run would measure the
                    # conversion; the TTL mixes cover this command instead.
                    continue
                layout = cmd.get("layout", "one")
                allowed, range_of = LAYOUTS[layout]
                where = f"set_matrix.commands.{cmd_name}"
                if range_of == "toggles" and not shape.get("toggles"):
                    raise ValueError(
                        f"{where} toggles members, so shape {shape_name} "
                        "needs 'toggles'"
                    )
                if expired_mix:
                    gone = expired_count(mix, shape["members"])
                    keyspacelen = {
                        "members": shape["members"] - gone,
                        "expired": gone,
                    }.get(range_of, shape.get(range_of))
                    preload_spec = build_expired_preload(
                        layout, shape, mix, key_prefix, ttl_seconds
                    )
                else:
                    keyspacelen = shape[range_of]
                    preload_spec = build_preload(
                        layout, shape, ttl, cmd, key_prefix, ttl_seconds
                    )
                for pipeline in pipelines:
                    scenario = {
                        "id": f"{shape_name}.{mix_name}.{cmd_name}.P{pipeline}",
                        "description": (
                            f"{cmd_name} on {shape_name}, TTL mix {mix_name}, "
                            f"pipeline {pipeline}"
                        ),
                        "restart_before": True,
                        "preload": copy.deepcopy(preload_spec),
                        "keyspacelen": keyspacelen,
                        "pipeline": pipeline,
                        "duration": duration,
                    }
                    if "window" in matrix:
                        scenario["window"] = list(matrix["window"])
                    if cmd.get("requires"):
                        scenario["requires_commands"] = list(cmd["requires"])
                    if "command" in cmd:
                        scenario["command"] = _render(
                            cmd["command"], values, allowed, where
                        )
                        scenario["clients"] = clients
                    else:
                        scenario["type"] = "mixed"
                        scenario["writes"] = [
                            {
                                "id": f"{i + 1}-{template.split()[0].lower()}",
                                "command": _render(template, values, allowed, where),
                                "clients": max(1, clients // len(cmd["writes"])),
                            }
                            for i, template in enumerate(cmd["writes"])
                        ]
                    scenarios.append(scenario)
            if scenarios:
                groups.append(
                    {
                        "group": len(groups) + 1,
                        "description": f"{shape_name}, TTL mix {mix_name}",
                        "scenarios": scenarios,
                    }
                )
    if not groups:
        raise ValueError("set_matrix selects no scenarios")
    return groups


# The fields of a set command matrix; the config's other fields are run-level.
DEFAULTS: Dict[str, Any] = {}
RUN_FIELDS = (
    "test_name",
    "per_second_sampling",
    "server",
    "port",
    "cluster_mode",
    "tls_mode",
)
FIELDS = MATRIX_KEYS | set(RUN_FIELDS)


def check(cfg: Dict[str, Any], where: str) -> None:
    for section in ("shapes", "ttl_mixes", "commands"):
        if not isinstance(cfg.get(section), dict) or not cfg[section]:
            raise ValueError(f"{where}: {section} must be a non-empty object")


def matrix_block(cfg: Dict[str, Any]) -> Dict[str, Any]:
    return {k: copy.deepcopy(cfg[k]) for k in cfg if k in MATRIX_KEYS}


def vpb_settings(cfg: Dict[str, Any]) -> Dict[str, Any]:
    """The run config: the set_matrix block, which benchmark.py compiles into test groups, and run-level fields."""
    out = {"set_matrix": matrix_block(cfg)}
    for k in ("test_name", "per_second_sampling"):
        if k in cfg:
            out[k] = cfg[k]
    if "server" in cfg:
        out["custom-server-configs"] = cfg["server"]
    for k in ("port", "cluster_mode", "tls_mode"):
        if k in cfg:
            out[k] = cfg[k]
    return out
