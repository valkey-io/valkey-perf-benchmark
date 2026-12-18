"""Tests for scenarios/lib.py: selecting, checking and running scenario configs."""

import argparse
import json
import logging
import re
import sys
from pathlib import Path

import pytest

import benchmark
from benchmark import load_configs
from scenarios import lib
from valkey_benchmark import READ_COMMANDS, WRITE_COMMANDS

ROOT = Path(__file__).resolve().parents[1]
SHIPPED = [
    (scenario, name)
    for scenario in lib.scenario_names()
    for name in lib.config_names(scenario)
]
RUNNERS = [lib.runner(scenario) for scenario in lib.scenario_names()]
TIERING = ["read-write/tiering"]
# The tiering set's configs, one cell each, in the order configs/tiering.json ran them.
TIERING_CONFIGS = [
    "tiering-4m-zipf-80-20",
    "tiering-4m-uniform-80-20",
    "tiering-4m-zipf-50-50",
    "tiering-4m-zipf-80-20-ttl",
    "tiering-500b-zipf-80-20",
    "tiering-5kb-zipf-80-20",
]


def _parse(*argv):
    """The selection flag as benchmark.py --v2 parses it."""
    p = argparse.ArgumentParser()
    lib.add_select_args(p)
    return p.parse_args(argv)


def _cells(scenario, cfg):
    """The cells one loaded config runs."""
    return [c["cell"] for c in lib.runner(scenario).cells(cfg)]


class TestShippedConfigs:
    def test_every_scenario_has_configs(self):
        """A new scenario is a new directory, so the list is open: the shipped two are in it, and
        every scenario that is there has configs."""
        assert {"commands", "read-write"} <= set(lib.scenario_names())
        assert all(lib.config_names(s) for s in lib.scenario_names())

    @pytest.mark.parametrize("scenario, name", SHIPPED)
    def test_no_shipped_config_has_groups_cells_or_a_description(self, scenario, name):
        text = (lib.ROOT / scenario / "configs" / f"{name}.json").read_text()
        assert not set(json.loads(text)) & set(lib.ONE_CELL)


class TestOneCell:
    """A config is one cell: check() refuses groups, a list of cells and a description in every scenario,
    with the config named and what a config is instead."""

    @pytest.mark.parametrize(
        "scenario, name", [("commands", "set"), ("read-write", "sampler-smoke-set")]
    )
    @pytest.mark.parametrize(
        "key, value, message",
        [
            (
                "groups",
                [{"group": 1, "cells": [{}]}],
                "a config is one cell, so it has no groups: its top-level fields are "
                "the cell's fields",
            ),
            (
                "cells",
                [{}],
                "a config is one cell, so it has no list of cells: its top-level fields "
                "are the cell's fields",
            ),
            ("description", "d", "a config has no description: the cell is its fields"),
        ],
    )
    def test_it_is_refused_when_the_config_loads(
        self, tmp_path, monkeypatch, scenario, name, key, value, message
    ):
        root = tmp_path / "scenarios"
        (root / scenario / "configs").mkdir(parents=True)
        (root / scenario / "run.py").write_text(
            (lib.ROOT / scenario / "run.py").read_text()
        )
        doc = json.loads((lib.ROOT / scenario / "configs" / f"{name}.json").read_text())
        doc[key] = value
        (root / scenario / "configs" / "x.json").write_text(json.dumps(doc))
        monkeypatch.setattr(lib, "ROOT", root)
        monkeypatch.setattr(lib, "_RUNNERS", {})
        with pytest.raises(ValueError, match=f"^{scenario}/x: {re.escape(message)}$"):
            lib.load(scenario, "x")

    def test_both_runners_refuse_them(self, monkeypatch):
        seen = []
        monkeypatch.setattr(
            lib, "check_one_cell", lambda cfg, where: seen.append(where)
        )
        lib.load("commands", "set")
        lib.load("read-write", "sampler-smoke-set")
        assert seen == ["commands/set", "read-write/sampler-smoke-set"]


class TestLoad:
    def test_unknown_field_is_refused(self, tmp_path, monkeypatch):
        root = tmp_path / "scenarios"
        (root / "x" / "configs").mkdir(parents=True)
        (root / "x" / "run.py").write_text(
            "DEFAULTS = {'a': 1}\nFIELDS = {'b'}\n" "def check(cfg, where):\n    pass\n"
        )
        (root / "x" / "configs" / "ok.json").write_text('{"b": 2}')
        (root / "x" / "configs" / "bad.json").write_text('{"c": 2}')
        monkeypatch.setattr(lib, "ROOT", root)
        monkeypatch.setattr(lib, "_RUNNERS", {})
        assert lib.load("x", "ok") == {"a": 1, "b": 2, "name": "ok"}
        with pytest.raises(ValueError, match="unknown fields c"):
            lib.load("x", "bad")

    def test_a_read_write_config_without_tls_or_cluster_mode_runs_with_both_off(
        self, tmp_path, monkeypatch
    ):
        """benchmark.py reads tls_mode and cluster_mode off the run config, so DEFAULTS sets both, and the
        cell's tls_mode is the run's."""
        import shutil

        root = tmp_path / "scenarios"
        shutil.copytree(lib.ROOT, root)
        (root / "read-write" / "configs" / "bare.json").write_text(
            json.dumps({"clients": 4, "read_pct": 100})
        )
        monkeypatch.setattr(lib, "ROOT", root)
        monkeypatch.setattr(lib, "_RUNNERS", {})
        run = lib.load("read-write", "bare")
        assert run["tls_mode"] is False and run["cluster_mode"] is False
        (cell,) = lib.cells(["read-write/bare"])
        assert cell["cell"]["tls_mode"] is run["tls_mode"]

    def test_unknown_scenario_and_config(self):
        with pytest.raises(ValueError, match="unknown scenario"):
            lib.load("nope", "default")
        with pytest.raises(ValueError, match="has no config"):
            lib.load("commands", "nope")


class TestSets:
    def test_a_set_names_its_configs_in_order(self):
        assert lib.configs_of(TIERING) == [("read-write", n) for n in TIERING_CONFIGS]

    def test_a_set_selects_and_nothing_else(self, tmp_path, monkeypatch):
        sets = tmp_path / "scenarios" / "x" / "sets"
        sets.mkdir(parents=True)
        (sets.parent / "configs").mkdir()
        (sets.parent / "configs" / "c.json").write_text("{}")
        (sets / "ok.json").write_text('{"description": "d", "configs": ["c"]}')
        (sets / "override.json").write_text('{"configs": ["c"], "duration": 5}')
        (sets / "empty.json").write_text('{"configs": []}')
        monkeypatch.setattr(lib, "ROOT", tmp_path / "scenarios")
        assert lib.load_set("x", "ok")["configs"] == ["c"]
        with pytest.raises(ValueError, match="cannot set duration"):
            lib.load_set("x", "override")
        with pytest.raises(ValueError, match="non-empty list"):
            lib.load_set("x", "empty")

    @pytest.mark.parametrize("entry", ["", "Tiering", "x/y", 7, None, ["a"], "typo"])
    def test_an_entry_that_is_not_a_config_name_is_refused_by_index(
        self, entry, tmp_path, monkeypatch
    ):
        """An entry naming no config of the scenario ("typo" included) is refused naming the set and index."""
        sets = tmp_path / "scenarios" / "x" / "sets"
        sets.mkdir(parents=True)
        (sets.parent / "configs").mkdir()
        (sets.parent / "configs" / "ok.json").write_text("{}")
        (sets / "s.json").write_text(json.dumps({"configs": ["ok", entry]}))
        monkeypatch.setattr(lib, "ROOT", tmp_path / "scenarios")
        with pytest.raises(ValueError, match=r"x/sets/s: 'configs\[1\]' is"):
            lib.load_set("x", "s")

    def test_an_unknown_set_is_refused(self):
        with pytest.raises(ValueError, match="has no set"):
            lib.load_set("read-write", "nope")

    def test_a_sets_names_and_configs_match(self, monkeypatch):
        """A set is read once, and the name each config records is that config's own."""
        reads = []
        real = lib.load_set
        monkeypatch.setattr(
            lib, "load_set", lambda s, n: reads.append((s, n)) or real(s, n)
        )
        pairs = lib.configs_of(TIERING)
        assert reads == [("read-write", "tiering")]
        assert [lib.load(s, n)["name"] for s, n in pairs] == TIERING_CONFIGS

    def test_a_json_syntax_error_names_the_file(self, tmp_path, monkeypatch):
        root = tmp_path / "scenarios"
        (root / "x" / "configs").mkdir(parents=True)
        (root / "x" / "sets").mkdir()
        (root / "x" / "run.py").write_text("DEFAULTS = {}\nFIELDS = {'b'}\n")
        (root / "x" / "configs" / "bad.json").write_text('{\n  "b": 2,\n}\n')
        (root / "x" / "sets" / "badset.json").write_text(
            '{\n  "configs": ["bad"],\n}\n'
        )
        monkeypatch.setattr(lib, "ROOT", root)
        monkeypatch.setattr(lib, "_RUNNERS", {})
        message = "Expecting property name enclosed in double quotes: line 3 column 1"
        with pytest.raises(ValueError, match=f"^x/bad: {message}"):
            lib.load("x", "bad")
        with pytest.raises(ValueError, match=f"^x/badset: {message}"):
            lib.load_set("x", "badset")


class TestSelection:
    def test_nothing_selected_selects_nothing(self):
        """benchmark.py runs its own default config file when --scenarios selects nothing."""
        assert lib.selected(_parse()) == []

    def test_entries_run_in_the_order_given(self):
        args = _parse("--scenarios", "read-write/tiering, commands/get,commands/set")
        assert lib.selected(args) == [
            "read-write/tiering",
            "commands/get",
            "commands/set",
        ]
        assert lib.configs_of(lib.selected(args)) == [
            ("read-write", n) for n in TIERING_CONFIGS
        ] + [("commands", "get"), ("commands", "set")]

    def test_the_basic_set_runs_set_then_get(self):
        assert lib.configs_of(["commands/basic"]) == [
            ("commands", "set"),
            ("commands", "get"),
        ]

    def test_a_scenario_name_runs_all_its_configs_in_name_order(self):
        assert lib.configs_of(["commands"]) == [
            ("commands", name) for name in lib.config_names("commands")
        ]
        assert lib.configs_of(["read-write"]) == [
            ("read-write", name) for name in lib.config_names("read-write")
        ]

    @pytest.mark.parametrize("value", ["", " "])
    def test_an_empty_selection_is_refused(self, value):
        with pytest.raises(ValueError, match="takes no empty value"):
            lib.selected(_parse("--scenarios", value))

    @pytest.mark.parametrize("value", [",", ", ,", "commands,", ",commands"])
    def test_an_empty_entry_is_refused(self, value):
        with pytest.raises(ValueError, match="no empty entry"):
            lib.selected(_parse("--scenarios", value))

    @pytest.mark.parametrize("value", ["nope", "nope/tiering", "../x"])
    def test_an_unknown_scenario_is_named_as_one(self, value):
        with pytest.raises(ValueError, match="unknown scenario"):
            lib.configs_of([value])

    @pytest.mark.parametrize(
        "value", ["commands/", "commands/nope", "commands/a/b", "read-write/Tiering"]
    )
    def test_a_name_that_is_no_config_or_set_is_refused(self, value):
        with pytest.raises(ValueError, match="has no config or set"):
            lib.configs_of([value])


RUN_FIELD_REFUSED = [
    ({"io_threads": []}, "io_threads must be a positive integer or a non-empty list"),
    ({"io_threads": 0}, "io_threads must be a positive integer or a non-empty list"),
    ({"io_threads": "4"}, "io_threads must be a positive integer or a non-empty list"),
    ({"io_threads": True}, "io_threads must be a positive integer or a non-empty list"),
    (
        {"io_threads": [1, 0]},
        "io_threads must be a positive integer or a non-empty list",
    ),
    ({"tls_mode": "yes"}, "tls_mode must be true or false"),
    ({"tls_mode": 1}, "tls_mode must be true or false"),
    ({"cluster_mode": "no"}, "cluster_mode must be true or false"),
    ({"cluster_mode": 0}, "cluster_mode must be true or false"),
    (
        {"cluster_mode": [True, False]},
        "a config is one cell, so cluster_mode is one value, not a list: "
        "each cluster_mode value is its own config",
    ),
    (
        {"cluster_mode": [True]},
        "a config is one cell, so cluster_mode is one value, not a list",
    ),
    ({"cluster_mode": []}, "a config is one cell, so cluster_mode is one value"),
    ({"server_configs": ["maxmemory", "1gb"]}, "server_configs must be an object"),
    ({"server_configs": "maxmemory 1gb"}, "server_configs must be an object"),
    (
        {"server_configs": {"maxmemory": True}},
        "server_configs.maxmemory must be a string or a number",
    ),
    (
        {"server_configs": {"save": None}},
        "server_configs.save must be a string or a number",
    ),
    ({"test_name": ""}, "test_name must be a non-empty string"),
    ({"test_name": "  "}, "test_name must be a non-empty string"),
    ({"test_name": 7}, "test_name must be a non-empty string"),
    ({"port": 0}, "port must be an integer from 1 to 65535"),
    ({"port": 65536}, "port must be an integer from 1 to 65535"),
    ({"port": "6379"}, "port must be an integer from 1 to 65535"),
    ({"port": True}, "port must be an integer from 1 to 65535"),
    ({"port": 6379.0}, "port must be an integer from 1 to 65535"),
    ({"benchmark_threads": 0}, "benchmark_threads must be a positive integer"),
    ({"benchmark_threads": True}, "benchmark_threads must be a positive integer"),
    ({"benchmark_threads": "2"}, "benchmark_threads must be a positive integer"),
    ({"duration": 0}, "duration must be a positive integer"),
    ({"duration": -1}, "duration must be a positive integer"),
    ({"duration": 1.5}, "duration must be a positive integer"),
    ({"duration": True}, "duration must be a positive integer"),
    ({"duration": "15"}, "duration must be a positive integer"),
    (
        {"cpu_allocation": [8, 24]},
        "cpu_allocation must be an object of cores_per_server, cores_per_client, "
        "servers, clients",
    ),
    (
        {"cpu_allocation": {"cores_per_server": 8, "cores_per_client": 24, "x": 1}},
        "cpu_allocation must be an object of",
    ),
    (
        {"cpu_allocation": {"cores_per_client": 24}},
        "cpu_allocation.cores_per_server must be a positive integer",
    ),
    (
        {"cpu_allocation": {"cores_per_server": 0, "cores_per_client": 24}},
        "cpu_allocation.cores_per_server must be a positive integer",
    ),
    (
        {"cpu_allocation": {"cores_per_server": 8, "cores_per_client": True}},
        "cpu_allocation.cores_per_client must be a positive integer",
    ),
    (
        {"cpu_allocation": {"cores_per_server": 8, "cores_per_client": "24"}},
        "cpu_allocation.cores_per_client must be a positive integer",
    ),
    (
        {
            "cpu_allocation": {
                "cores_per_server": 1,
                "cores_per_client": 1,
                "servers": "0-3",
            }
        },
        "cpu_allocation.servers must be a non-empty list of CPU ranges",
    ),
    (
        {
            "cpu_allocation": {
                "cores_per_server": 1,
                "cores_per_client": 1,
                "clients": ["4-x"],
            }
        },
        "Invalid cpu_allocation.clients",
    ),
    ({"server_cpu_range": 3}, "'server_cpu_range' must be a string"),
    ({"client_cpu_range": "a-b"}, "Invalid client_cpu_range"),
    ({"build_args": "BUILD_EXT_STORAGE=yes"}, "'build_args' must be a list of strings"),
    ({"build_args": ["BUILD_TLS=yes"]}, "'build_args' cannot set 'BUILD_TLS'"),
    (
        {"per_second_sampling": "yes"},
        "'per_second_sampling' must be a boolean or an object",
    ),
]


class TestRunFields:
    """Both runners check the run-level fields with the one helper, so a value the run would read
    differently from its cell, or sweep as nothing, is refused with the config named."""

    @pytest.mark.parametrize(
        "scenario, name", [("commands", "set"), ("read-write", "sampler-smoke-set")]
    )
    @pytest.mark.parametrize("over, message", RUN_FIELD_REFUSED)
    def test_a_bad_run_field_is_refused_naming_the_config(
        self, scenario, name, over, message
    ):
        cfg = dict(lib.load(scenario, name), **over)
        with pytest.raises(
            ValueError, match=f"^{scenario}/{name}: {re.escape(message)}"
        ):
            lib.runner(scenario).check(cfg, f"{scenario}/{name}")

    @pytest.mark.parametrize(
        "over",
        [
            {"io_threads": 4},
            {"cluster_mode": True},
            {"server_configs": {}},
            {"io_threads": None, "server_configs": None},
            {"test_name": "t", "port": 65535, "benchmark_threads": 2, "duration": 30},
            {"server_configs": {"maxmemory": "1gb", "maxmemory-samples": 5}},
            {
                "cpu_allocation": {
                    "cores_per_server": 2,
                    "cores_per_client": 2,
                    "servers": ["0-1"],
                    "clients": ["2-3"],
                }
            },
            {"server_cpu_range": "0-1", "client_cpu_range": "2-3"},
            {"build_args": ["BUILD_EXT_STORAGE=yes"], "per_second_sampling": True},
        ],
    )
    def test_good_run_fields_pass_in_both(self, over):
        for scenario, name in (
            ("commands", "set"),
            ("read-write", "sampler-smoke-set"),
        ):
            lib.runner(scenario).check(dict(lib.load(scenario, name), **over), "t")

    @pytest.mark.parametrize(
        "field, value",
        [
            ("command", ["SET", "GET"]),
            ("data_size", [16, 128]),
            ("keyspace", [10000000]),
            ("pipeline", [1, 10]),
            ("clients", [50]),
            ("io_threads", [1, 4]),
        ],
    )
    def test_a_commands_config_is_one_cell_so_a_list_is_refused(self, field, value):
        """A config is one cell, as in read-write: each cell field is one value, even a list of one."""
        cfg = dict(lib.load("commands", "set"), **{field: value})
        with pytest.raises(
            ValueError,
            match=f"^commands/set: a config is one cell, so {field} is one value, not a "
            f"list: each {field} value is its own config$",
        ):
            lib.runner("commands").check(cfg, "commands/set")

    def test_both_runners_call_the_helper(self, monkeypatch):
        seen = []
        monkeypatch.setattr(
            lib, "check_run_fields", lambda cfg, where, identity: seen.append(where)
        )
        lib.load("commands", "set")
        lib.load("read-write", "sampler-smoke-set")
        assert seen == ["commands/set", "read-write/sampler-smoke-set"]


# Each server setting CELL_SERVER_KEYS maps to a cell field, with the config field the refusal names.
MAPPED_SERVER_KEYS = [
    (key, field.replace("-", "_"))
    for field, keys in lib.CELL_SERVER_KEYS.items()
    for key in keys
]
SCENARIO_CONFIGS = [("commands", "set"), ("read-write", "tiering-4m-zipf-80-20")]


class TestServerConfigsSetNoCellField:
    """A server setting that sets or overrides a cell field is refused in server_configs, in every scenario,
    naming the cell field to set instead. Any other server setting stays open."""

    def test_every_identity_field_of_every_scenario_is_mapped(self):
        for scenario in lib.scenario_names():
            assert set(lib.runner(scenario).IDENTITY) <= set(lib.CELL_SERVER_KEYS)

    def test_the_mapping_is_io_threads_tls_and_cluster_mode(self):
        assert MAPPED_SERVER_KEYS == [
            ("io-threads", "io_threads"),
            ("tls-port", "tls_mode"),
            ("port", "tls_mode"),
            ("tls-cert-file", "tls_mode"),
            ("tls-key-file", "tls_mode"),
            ("tls-ca-cert-file", "tls_mode"),
            ("cluster-enabled", "cluster_mode"),
            ("cluster-port", "cluster_mode"),
            ("cluster-config-file", "cluster_mode"),
        ]

    @pytest.mark.parametrize("scenario, name", SCENARIO_CONFIGS)
    @pytest.mark.parametrize("key, field", MAPPED_SERVER_KEYS)
    def test_a_server_setting_of_a_cell_field_is_refused(
        self, scenario, name, key, field
    ):
        cfg = lib.load(scenario, name)
        cfg["server_configs"] = dict(cfg.get("server_configs") or {}, **{key: "4"})
        with pytest.raises(
            ValueError,
            match=f"^{scenario}/{name}: server_configs.{re.escape(key)}: set {field} "
            "instead$",
        ):
            lib.runner(scenario).check(cfg, f"{scenario}/{name}")

    @pytest.mark.parametrize("scenario, name", SCENARIO_CONFIGS)
    def test_the_names_are_case_insensitive_as_the_servers_are(self, scenario, name):
        cfg = dict(lib.load(scenario, name), server_configs={"IO-Threads": 4})
        with pytest.raises(
            ValueError, match="server_configs.IO-Threads: set io_threads instead$"
        ):
            lib.runner(scenario).check(cfg, f"{scenario}/{name}")

    @pytest.mark.parametrize("scenario, name", SCENARIO_CONFIGS)
    def test_a_setting_of_no_cell_field_is_accepted_recorded_and_splits_no_cell(
        self, scenario, name
    ):
        cfg = lib.load(scenario, name)
        expected = _cells(scenario, cfg)
        settings = {
            "maxmemory": "1gb",
            "io-threads-do-reads": "yes",
            "tls-ciphers": "x",
        }
        cfg["server_configs"] = settings
        lib.runner(scenario).check(cfg, f"{scenario}/{name}")
        assert _cells(scenario, cfg) == expected


class TestConfigOrSet:
    """<scenario>/<name> names a config or a set, and never both: a scenario's configs and sets cannot share
    a name, so the name alone says which it is."""

    def test_no_shipped_scenario_has_a_config_and_a_set_of_one_name(self):
        for scenario in lib.scenario_names():
            assert not set(lib.config_names(scenario)) & set(lib.set_names(scenario))

    def test_a_name_in_both_is_refused(self, tmp_path, monkeypatch):
        root = tmp_path / "scenarios"
        for sub in ("configs", "sets"):
            (root / "x" / sub).mkdir(parents=True)
        (root / "x" / "run.py").write_text("DEFAULTS = {}\nFIELDS = set()\n")
        (root / "x" / "configs" / "both.json").write_text("{}")
        (root / "x" / "configs" / "only.json").write_text("{}")
        (root / "x" / "sets" / "both.json").write_text('{"configs": ["only"]}')
        (root / "x" / "sets" / "group.json").write_text('{"configs": ["only", "both"]}')
        monkeypatch.setattr(lib, "ROOT", root)
        monkeypatch.setattr(lib, "_RUNNERS", {})
        with pytest.raises(ValueError, match="x/both is both a config and a set"):
            lib.configs_of(["x/both"])
        assert lib.configs_of(["x/only"]) == [("x", "only")]
        assert lib.configs_of(["x/group"]) == [("x", "only"), ("x", "both")]


class TestConfigErrors:
    """Under --v2, a config that cannot be read or found prints its message and stops, with no traceback."""

    def _main(self, monkeypatch, capsys, *argv):
        monkeypatch.setattr(sys, "argv", ["benchmark.py", "--v2", *argv])
        with pytest.raises(SystemExit) as exit:
            benchmark.main()
        return exit.value.code, capsys.readouterr().err

    def test_an_unknown_selector(self, monkeypatch, capsys):
        code, err = self._main(monkeypatch, capsys, "--scenarios", "commands/nope")
        assert code == 2
        assert (
            err.strip()
            == "ERROR: commands has no config or set 'nope'; configs: "
            + ", ".join(lib.config_names("commands"))
            + "; sets: "
            + ", ".join(lib.set_names("commands"))
        )

    def test_no_selection_is_refused_and_loads_no_config_file(
        self, monkeypatch, capsys
    ):
        """--scenarios is the only selector, so --v2 has no default config file to fall back to."""
        loaded = []
        monkeypatch.setattr(
            benchmark, "load_configs", lambda path: loaded.append(path) or []
        )
        code, err = self._main(monkeypatch, capsys)
        assert loaded == []
        assert code == 2
        assert (
            err.strip()
            == "ERROR: --v2 runs what --scenarios selects, so it needs --scenarios"
        )

    def test_an_unknown_selector_from_the_cells_command(self, capsys):
        """The cells command reports a bad selection as benchmark.py --v2 does: one ERROR line and exit 2."""
        assert lib.main(["cells", "--scenarios", "commands/nope"]) == 2
        err = capsys.readouterr().err
        assert err.startswith("ERROR: commands has no config or set 'nope'")
        assert len(err.strip().splitlines()) == 1


class TestRunConfigs:

    def test_a_config_file_is_still_read_as_it_is(self, tmp_path):
        doc = [
            {
                "test_name": "x",
                "test_groups": [
                    {"group": 1, "scenarios": [{"id": "a", "test": "SET"}]}
                ],
            }
        ]
        path = tmp_path / "custom.json"
        path.write_text(json.dumps(doc))
        assert load_configs(str(path)) == doc


class TestUnsupportedCommands:
    def test_a_named_config_is_refused(self):
        cfg = dict(lib.load("commands", "set"), command="XRANGE")
        with pytest.raises(ValueError, match="unsupported command: XRANGE"):
            lib.runner("commands").check(cfg, "commands/set")

    def test_a_config_file_still_skips_it_with_a_warning(self, tmp_path, caplog):
        path = tmp_path / "raw.json"
        path.write_text(
            json.dumps(
                [
                    {
                        "test_name": "raw",
                        "duration": 1,
                        "keyspacelen": [10],
                        "data_sizes": [16],
                        "pipelines": [1],
                        "clients": [1],
                        "commands": ["GET", "XRANGE"],
                        "cluster_mode": False,
                        "tls_mode": False,
                        "warmup": 0,
                    }
                ]
            )
        )
        with caplog.at_level(logging.WARNING):
            (cfg,) = load_configs(str(path))
        steps = [s["test"] for g in cfg["test_groups"] for s in g["scenarios"]]
        assert steps == ["GET"]
        assert "Unsupported command: XRANGE" in caplog.text

    def test_the_readme_lists_every_supported_command(self):
        """The README's list is this list, so it has nothing missing and no duplicates."""
        block = (ROOT / "README.md").read_text().split("Supported commands:", 1)[1]
        listed = re.findall(r'"([A-Z]+)"', block.split("```")[1])
        assert sorted(listed) == sorted(set(listed))
        assert set(listed) == set(READ_COMMANDS + WRITE_COMMANDS)


class TestCellIdentity:
    @pytest.mark.parametrize("scenario, name", SHIPPED)
    def test_a_cell_fills_exactly_the_fields_the_scenario_declares(
        self, scenario, name
    ):
        mod = lib.runner(scenario)
        for cell in mod.cells(lib.load(scenario, name)):
            assert set(cell) == {"cell"}
            assert set(cell["cell"]) == set(mod.IDENTITY)

    def test_the_basic_set_is_one_set_cell_and_one_get_cell(self):
        cell = {
            "data_size": 16,
            "keyspace": 10000000,
            "pipeline": 10,
            "clients": 50,
            "io-threads": 1,
            "tls_mode": False,
            "cluster_mode": False,
        }
        assert lib.cells(["commands/basic"]) == [
            {
                "scenario": "commands",
                "config": name,
                "cell": dict(command=command, **cell),
            }
            for name, command in (("set", "SET"), ("get", "GET"))
        ]

    def test_commands_counts_unset_io_threads_as_one(self):
        """The server runs one io thread either way, so unset and 1 are the same cell."""
        cfg = lib.load("commands", "set")
        assert "io_threads" not in cfg
        assert _cells("commands", cfg) == _cells("commands", dict(cfg, io_threads=1))
        assert _cells("commands", cfg)[0]["io-threads"] == 1

    def test_commands_cells_hold_tls_and_cluster_mode(self):
        """TLS and cluster mode change what a run measures, so on and off are different cells."""
        cfg = dict(lib.load("commands", "set"), cluster_mode=True, tls_mode=True)
        assert _cells("commands", cfg)[0]["tls_mode"] is True
        assert _cells("commands", cfg)[0]["cluster_mode"] is True
        assert _cells("commands", dict(cfg, tls_mode=False)) != _cells("commands", cfg)
        off = _cells("commands", dict(cfg, cluster_mode=False))
        assert off != _cells("commands", cfg) and off[0]["cluster_mode"] is False

    @pytest.mark.parametrize("name", ["sampler-smoke-set", "tiering-4m-zipf-80-20"])
    def test_read_write_cells_hold_cluster_mode(self, name):
        """A read-write config without cluster_mode runs with it off (DEFAULTS), its cell reads the run's
        value, and on and off are different cells."""
        rw = lib.runner("read-write")
        cfg = lib.load("read-write", name)
        assert rw.DEFAULTS["cluster_mode"] is False
        assert cfg["cluster_mode"] is False
        (off,) = rw.cells(cfg)
        (on,) = rw.cells(dict(cfg, cluster_mode=True))
        assert (off["cell"]["cluster_mode"], on["cell"]["cluster_mode"]) == (
            False,
            True,
        )

    @pytest.mark.parametrize("name", ["sampler-smoke-set", "tiering-500b-zipf-80-20"])
    def test_read_write_unset_io_threads_is_one_io_thread(self, name):
        """As in commands: the server runs one io thread either way, so unset and 1 are the same cell."""
        cfg = dict(lib.load("read-write", name))
        cfg.pop("io_threads", None)
        assert _cells("read-write", cfg) == _cells(
            "read-write", dict(cfg, io_threads=1)
        )
        assert {c["io-threads"] for c in _cells("read-write", cfg)} == {1}
        assert _cells("read-write", dict(cfg, io_threads=4)) != _cells(
            "read-write", cfg
        )

    @pytest.mark.parametrize("name", ["sampler-smoke-set", "tiering-500b-zipf-80-20"])
    def test_read_write_cells_hold_tls(self, name):
        """As in commands: TLS changes what a run measures, so on and off are different cells, and a config
        without tls_mode runs without TLS."""
        rw = lib.runner("read-write")
        cfg = dict(lib.load("read-write", name))
        cfg["tls_mode"] = rw.DEFAULTS["tls_mode"]
        assert {c["tls_mode"] for c in _cells("read-write", cfg)} == {False}
        assert _cells("read-write", cfg) == _cells(
            "read-write", dict(cfg, tls_mode=False)
        )
        on = _cells("read-write", dict(cfg, tls_mode=True))
        assert {c["tls_mode"] for c in on} == {True}
        assert on != _cells("read-write", cfg)

    def test_both_scenarios_hold_io_threads_and_tls(self):
        for mod in RUNNERS:
            assert {"io-threads", "tls_mode"} <= set(mod.IDENTITY)

    def test_a_cell_of_a_mixed_read_write_config(self):
        cells = lib.cells(
            ["read-write/tiering-500b-zipf-80-20", "read-write/tiering-5kb-zipf-80-20"]
        )
        assert [c["cell"] for c in cells] == [
            {
                "datatype": "string",
                "items_per_key": None,
                "data_size": 500,
                "keyspace": 2410744,
                "pipeline": 1,
                "clients": 200,
                "read_pct": 80,
                "access_pattern": {"zipfian": 1.0},
                "ttl": None,
                "io-threads": 1,
                "tls_mode": False,
                "cluster_mode": False,
            },
            {
                "datatype": "string",
                "items_per_key": None,
                "data_size": 5000,
                "keyspace": 776956,
                "pipeline": 1,
                "clients": 200,
                "read_pct": 80,
                "access_pattern": {"zipfian": 1.0},
                "ttl": None,
                "io-threads": 1,
                "tls_mode": False,
                "cluster_mode": False,
            },
        ]
        assert all("group" not in c for c in cells)

    def test_the_cells_of_a_set_run_in_its_order(self):
        assert [c["config"] for c in lib.cells(TIERING)] == TIERING_CONFIGS

    def test_every_tiering_cell_has_its_own_identity(self):
        """The key distribution and the TTL change what is measured, so they make a cell."""
        cells = lib.cells(TIERING)
        identities = [json.dumps(c["cell"], sort_keys=True) for c in cells]
        assert len(set(identities)) == len(cells) == 6
        by_config = {c["config"]: c["cell"] for c in cells}
        assert by_config["tiering-4m-zipf-80-20"]["access_pattern"] == {"zipfian": 1.0}
        assert by_config["tiering-4m-uniform-80-20"]["access_pattern"] == "uniform"
        cell = by_config["tiering-4m-zipf-50-50"]
        assert (cell["clients"], cell["read_pct"]) == (200, 50)
        assert by_config["tiering-4m-zipf-80-20-ttl"]["ttl"] == 120

    def test_a_ttl_cell_keeps_its_identity_with_different_key_padding(self):
        """A ttl cell spells its keys and EX into the command strings, and padding them differently
        changes those strings. The cell is the config's own values, so it does not move.
        """
        rw = lib.runner("read-write")
        cfg = lib.load("read-write", "tiering-4m-zipf-80-20-ttl")
        padded = dict(cfg, keysize=120)
        rw.check(padded, "read-write/tiering-4m-zipf-80-20-ttl")
        assert _cells("read-write", padded) == _cells("read-write", cfg)
        assert _cells("read-write", cfg)[0] == {
            "datatype": "string",
            "items_per_key": None,
            "data_size": 512,
            "keyspace": 4000000,
            "pipeline": 1,
            "clients": 200,
            "read_pct": 80,
            "access_pattern": {"zipfian": 1.0},
            "ttl": 120,
            "io-threads": 1,
            "tls_mode": False,
            "cluster_mode": False,
        }

    @pytest.mark.parametrize(
        "server_configs",
        [
            None,
            {},
            {"maxmemory": "1gb", "ext-storage-enabled": "yes"},
            {"some-new-setting": "yes"},
        ],
    )
    def test_server_settings_never_split_a_cell(self, server_configs):
        """Tiering on, off or unset is the same cell: only the workload makes a cell."""
        cfg = lib.load("read-write", "tiering-4m-zipf-80-20")
        expected = _cells("read-write", cfg)
        if server_configs is None:
            cfg.pop("server_configs")
        else:
            cfg["server_configs"] = server_configs
        lib.runner("read-write").check(cfg, "read-write/tiering-4m-zipf-80-20")
        assert _cells("read-write", cfg) == expected

    def test_a_workload_setting_does_split_a_cell(self):
        cfg = lib.load("read-write", "tiering-4m-zipf-80-20")
        before = _cells("read-write", cfg)
        cfg["item_size"] = 64
        assert _cells("read-write", cfg) != before

    def test_key_size_does_not_make_a_cell(self):
        """No scenario's identity names the key size, so padding keys differently is the same cell."""
        assert not [f for mod in RUNNERS for f in mod.IDENTITY if "keysize" in f]
        cfg = lib.load("read-write", "tiering-4m-zipf-80-20")
        before = _cells("read-write", cfg)
        cfg["keysize"] = 120
        lib.runner("read-write").check(cfg, "read-write/tiering-4m-zipf-80-20")
        assert _cells("read-write", cfg) == before


class TestTimeValidation:
    @pytest.mark.parametrize(
        "over, match",
        [
            ({"duration": "120"}, "duration"),
            ({"duration": -1}, "duration"),
            ({"duration": 0}, "duration"),
            ({"duration": True}, "duration"),
            ({"warmup": "10"}, "warmup"),
            ({"warmup": -1}, "warmup"),
            ({"warmup": True}, "warmup"),
        ],
    )
    def test_commands_refuses_a_bad_duration_or_warmup(self, over, match):
        cfg = dict(lib.load("commands", "set"), **over)
        with pytest.raises(ValueError, match=match):
            lib.runner("commands").check(cfg, "commands/set")

    @pytest.mark.parametrize("field", ["keyspace", "data_size", "pipeline", "clients"])
    @pytest.mark.parametrize("value", [0, -1, "16", True, 1.5])
    def test_commands_names_the_config_in_a_bad_cell_field(self, field, value):
        """A cell field's error says which config it came from, not just the field."""
        cfg = dict(lib.load("commands", "set"), **{field: value})
        with pytest.raises(
            ValueError, match=f"^commands/set: '{field}' must be a positive integer$"
        ):
            lib.runner("commands").check(cfg, "commands/set")

    @pytest.mark.parametrize("duration", ["15", -1, 0, True, 1.5])
    def test_read_write_refuses_a_bad_duration(self, duration):
        rw = lib.runner("read-write")
        cfg = dict(rw.DEFAULTS, clients=4, read_pct=0, duration=duration)
        with pytest.raises(ValueError, match="duration must be a positive integer"):
            rw.check(cfg, "t")

    def test_read_write_refuses_a_bad_duration_in_a_mixed_config(self):
        rw = lib.runner("read-write")
        cfg = dict(rw.DEFAULTS, clients=2, read_pct=50, duration=True)
        with pytest.raises(ValueError, match="duration must be a positive integer"):
            rw.check(cfg, "t")


class TestCellsCommand:
    def test_it_prints_the_cells_of_a_selection(self, capsys):
        assert lib.main(["cells", "--scenarios", "read-write/sampler-smoke"]) == 0
        printed = json.loads(capsys.readouterr().out)
        assert [c["cell"]["datatype"] for c in printed] == ["string", "string"]
        assert all(set(c) == {"scenario", "config", "cell"} for c in printed)

    def test_it_lists_one_cell_per_config_and_refuses_a_list(self, monkeypatch):
        """The listing never expands a list into cells: a config is one cell, as the runners say."""
        mod = lib.runner("commands")
        real = mod.cells
        (one,) = lib.cells(["commands/get"])
        assert not any(isinstance(v, list) for v in one["cell"].values())

        def listed(cfg):
            (cell,) = real(cfg)
            return [dict(cell, cell=dict(cell["cell"], **{"io-threads": [1, 4]}))]

        monkeypatch.setattr(mod, "cells", listed)
        with pytest.raises(
            ValueError,
            match="^commands/get: a config is one cell, so io-threads is one value, not a list$",
        ):
            lib.cells(["commands/get"])

    def test_it_needs_a_selection(self, capsys):
        assert lib.main(["cells"]) == 2
        assert capsys.readouterr().err.startswith("ERROR: ")

    def test_list_prints_every_config_and_set(self, capsys):
        assert lib.main(["list"]) == 0
        out = capsys.readouterr().out.splitlines()
        assert out[0] == "commands: get set sets: basic"
        assert out[1].endswith("sets: sampler-smoke tiering")


class TestReadWrite:
    BASE = {
        "keyspace": 1000,
        "item_size": 64,
        "pipeline": 1,
        "duration": 10,
        "clients": 4,
        "read_pct": 75,
        "keysize": 20,
    }

    def _cfg(self, **over):
        cfg = dict(lib.runner("read-write").DEFAULTS)
        cfg.update(self.BASE)
        cfg.update(over)
        lib.runner("read-write").check(cfg, "t")
        return cfg

    @pytest.mark.parametrize(
        "pattern",
        [
            "zipfian",
            1.0,
            {"zipfian": 0},
            {"zipfian": "1.0"},
            {"zipfian": True},
            {"zipfian": 1.0, "keysize": 2},
            {},
        ],
    )
    def test_a_bad_access_pattern_is_refused(self, pattern):
        with pytest.raises(ValueError, match="access_pattern must be"):
            self._cfg(access_pattern=pattern)

    def test_the_old_zipfian_field_is_not_a_field(self, tmp_path, monkeypatch):
        configs = tmp_path / "scenarios" / "read-write" / "configs"
        configs.mkdir(parents=True)
        (tmp_path / "scenarios" / "read-write" / "run.py").write_text(
            (lib.ROOT / "read-write" / "run.py").read_text()
        )
        (configs / "z.json").write_text(json.dumps({"zipfian": 1.0}))
        monkeypatch.setattr(lib, "ROOT", tmp_path / "scenarios")
        monkeypatch.setattr(lib, "_RUNNERS", {})
        with pytest.raises(ValueError, match="unknown fields zipfian"):
            lib.load("read-write", "z")

    @pytest.mark.parametrize("read_pct", [0, 75, 100])
    @pytest.mark.parametrize(
        "key, value",
        [("write", "SET"), ("read", "GET"), ("write", "LPUSH"), ("read", None)],
    )
    def test_write_and_read_are_removed(self, key, value, read_pct):
        """datatype picks the commands: a config that sets write or read is refused, whatever the value."""
        rw = lib.runner("read-write")
        cfg = dict(rw.DEFAULTS, clients=4, read_pct=read_pct, **{key: value})
        with pytest.raises(
            ValueError,
            match=rf"^t: datatype picks the commands, so a config sets no {key}$",
        ):
            rw.check(cfg, "t")

    def test_write_and_read_are_no_cell_field(self):
        rw = lib.runner("read-write")
        assert not {"write", "read", "command"} & set(rw.IDENTITY)
        assert not {"write", "read"} & set(rw.DEFAULTS)

    @pytest.mark.parametrize(
        "over, match",
        [
            ({"ttl": 5, "keysize": None}, "ttl needs a keysize"),
            ({"ttl": 5, "keysize": 12}, "ttl needs a keysize"),
            ({"mix": {"writes": 1, "reads": 3}}, "mix is replaced by clients"),
            ({"id": "x"}, "^t: a cell has no id: it is named by its fields$"),
            ({"groups": []}, "^t: a config is one cell, so it has no groups"),
            ({"cells": [{}]}, "^t: a config is one cell, so it has no list of cells"),
            ({"description": "d"}, "^t: a config has no description"),
            ({"clients": None}, "clients must be a positive integer"),
            ({"clients": 0}, "clients must be a positive integer"),
            ({"restart_before": "yes"}, "every config starts from a fresh server"),
            ({"restart_before": 1}, "every config starts from a fresh server"),
            ({"populate_clients": 0}, "populate_clients must be a positive integer"),
            ({"populate_clients": "50"}, "populate_clients must be a positive integer"),
            ({"populate_retries": True}, "populate_retries must be a positive integer"),
        ],
    )
    def test_bad_mixed_configs_are_refused(self, over, match):
        with pytest.raises(ValueError, match=match):
            self._cfg(**over)

    @pytest.mark.parametrize(
        "clients, read_pct, writes, reads",
        [(200, 80, 40, 160), (200, 50, 100, 100), (4, 75, 1, 3), (10, 30, 7, 3)],
    )
    def test_clients_split_by_read_pct(
        self, clients, read_pct, writes, reads, scenario_context
    ):
        rw = lib.runner("read-write")
        cfg = self._cfg(clients=clients, read_pct=read_pct)
        rows = rw.run(cfg, scenario_context(cfg))
        assert [row["clients"] for row in rows] == [writes, reads]
        cell = rw.cells(cfg)[0]["cell"]
        assert (cell["clients"], cell["read_pct"]) == (clients, read_pct)
        assert "mix" not in cell

    @pytest.mark.parametrize("read_pct", [-1, 101, 7.5, "80", True, [80]])
    def test_a_read_pct_that_is_not_a_whole_percentage_is_refused(self, read_pct):
        with pytest.raises(
            ValueError,
            match=rf"^t: read_pct must be a whole number from 0 to 100, "
            rf"not {re.escape(repr(read_pct))}$",
        ):
            self._cfg(read_pct=read_pct)

    @pytest.mark.parametrize("clients, read_pct", [(3, 50), (150, 33), (7, 10)])
    def test_a_split_that_is_not_whole_clients_is_refused(self, clients, read_pct):
        """Nothing is rounded: the error names the config and both values."""
        reads = clients * read_pct / 100
        with pytest.raises(
            ValueError,
            match=rf"^t: clients {clients} and read_pct {read_pct} do not split "
            rf"into whole connections \({reads:g} would read\)$",
        ):
            self._cfg(clients=clients, read_pct=read_pct)

    def test_a_shipped_config_with_mix_or_an_id_is_refused_when_it_loads(
        self, tmp_path, monkeypatch
    ):
        root = tmp_path / "scenarios" / "read-write"
        (root / "configs").mkdir(parents=True)
        (root / "run.py").write_text((lib.ROOT / "read-write" / "run.py").read_text())
        doc = dict(self.BASE, id="zipf80")
        (root / "configs" / "id.json").write_text(json.dumps(doc))
        doc = dict(self.BASE, mix={"writes": 1, "reads": 3})
        del doc["read_pct"], doc["clients"]
        (root / "configs" / "mix.json").write_text(json.dumps(doc))
        monkeypatch.setattr(lib, "ROOT", tmp_path / "scenarios")
        monkeypatch.setattr(lib, "_RUNNERS", {})
        with pytest.raises(ValueError, match="^read-write/id: a cell has no id"):
            lib.load("read-write", "id")
        with pytest.raises(
            ValueError, match="^read-write/mix: mix is replaced by clients"
        ):
            lib.load("read-write", "mix")

    def test_no_shipped_config_names_a_cell_or_sets_mix(self):
        for name in lib.config_names("read-write"):
            text = (lib.ROOT / "read-write" / "configs" / f"{name}.json").read_text()
            assert not {"id", "mix"} & set(json.loads(text))

    def test_a_config_without_read_pct_is_refused_as_two_cells(self):
        """A write and then a read are two cells, so they are two configs."""
        rw = lib.runner("read-write")
        with pytest.raises(
            ValueError,
            match=r"^t: a config is one cell, so it sets read_pct: 0 runs the write, 100 the "
            r"read and 1 to 99 both at once; a write and then a read are two configs$",
        ):
            rw.check(dict(rw.DEFAULTS, clients=4), "t")

    @pytest.mark.parametrize("io_threads", [[1, 4], [1]])
    def test_a_list_of_io_threads_is_refused_as_a_cell_per_value(self, io_threads):
        with pytest.raises(
            ValueError,
            match=r"^t: a config is one cell, so io_threads is one number, not a list: "
            r"each io-threads value is its own config$",
        ):
            self._cfg(io_threads=io_threads)

    @pytest.mark.parametrize("name", lib.config_names("read-write"))
    def test_every_shipped_config_is_one_cell(self, name):
        assert len(lib.cells([f"read-write/{name}"])) == 1

    @pytest.mark.parametrize("read_pct", [0, 100, 75])
    def test_uniform_is_the_default_on_every_config(self, read_pct):
        """Writing "access_pattern": "uniform" is the same as leaving it out, on a read or write too."""
        rw = lib.runner("read-write")
        base = dict(rw.DEFAULTS, clients=4, read_pct=read_pct)
        uniform = dict(base, access_pattern="uniform")
        rw.check(base, "t")
        rw.check(uniform, "t")
        assert rw.cells(uniform) == rw.cells(base)
        assert rw.row_fields(uniform) == rw.row_fields(base)

    @pytest.mark.parametrize("alpha, canonical", [(1, 1.0), (2, 2.0), (0.9, 0.9)])
    def test_a_zipfian_alpha_is_one_number_form(self, alpha, canonical):
        """{"zipfian": 1} and {"zipfian": 1.0} are one cell and one row."""
        rw = lib.runner("read-write")
        a = self._cfg(access_pattern={"zipfian": alpha})
        b = self._cfg(access_pattern={"zipfian": canonical})
        assert rw.cells(a) == rw.cells(b)
        (cell,) = rw.cells(a)
        assert cell["cell"]["access_pattern"] == {"zipfian": canonical}
        assert type(cell["cell"]["access_pattern"]["zipfian"]) is float
        assert rw.row_fields(a) == rw.row_fields(b)
        assert rw.row_fields(a)["access_pattern"] == {"zipfian": canonical}

    @pytest.mark.parametrize("read_pct", [0, 100])
    def test_mixed_fields_need_a_read_pct_from_1_to_99(self, read_pct):
        rw = lib.runner("read-write")
        cfg = dict(
            rw.DEFAULTS, clients=4, read_pct=read_pct, access_pattern={"zipfian": 1.0}
        )
        with pytest.raises(
            ValueError, match="^t: access_pattern need a read_pct from 1 to 99$"
        ):
            rw.check(cfg, "t")

    @pytest.mark.parametrize(
        "over, match",
        [
            ({"read_pct": [80]}, "^t: read_pct must be a whole number"),
            ({"clients": "200"}, "^t: clients must be a positive integer"),
            ({"keysize": "100"}, "^t: keysize must be"),
        ],
    )
    def test_a_malformed_value_is_refused_by_name(self, over, match):
        """A JSON value of the wrong type is a validation error naming the config, not a TypeError."""
        with pytest.raises(ValueError, match=match):
            self._cfg(**over)


@pytest.mark.parametrize("cmd", ["SET", "GET"])
@pytest.mark.parametrize("cluster", [False, True])
def test_command_run(cmd, cluster, scenario_context):
    cfg = dict(
        lib.load("commands", cmd.lower()),
        server_configs={"maxmemory": "1gb"},
        cluster_mode=cluster,
    )
    cfg.pop("duration")
    cfg["requests"] = 23
    ctx = scenario_context(cfg)
    (row,) = lib.runner("commands").run(cfg, ctx)
    measured = ctx.argvs[-1]
    assert ctx.events[0] == "fresh"
    assert measured[measured.index("-t") + 1] == cmd
    assert ("--cluster" in measured) == cluster
    assert measured[measured.index("-n") + 1] == "23"
    assert measured[measured.index("--warmup") + 1] == str(cfg["warmup"])
    assert len(ctx.argvs) == (2 if cmd == "GET" else 1)
    if cmd == "GET":
        populate = ctx.argvs[0]
        assert populate[populate.index("-t") + 1] == "SET"
        assert populate[populate.index("-n") + 1] == "23"
        assert (
            populate[populate.index("--seed") + 1]
            == measured[measured.index("--seed") + 1]
        )
        assert "--sequential" in populate and "--warmup" not in populate
    assert (row["test_id"], row["scenario"], row["test_phase"], row["status"]) == (
        cmd,
        "commands",
        "test",
        "success",
    )
    assert (row["command"], row["keyspace"], row["io_threads"]) == (
        cmd,
        cfg["keyspace"],
        1,
    )
    assert row["server_configs"] == cfg["server_configs"]
    assert row["server_configs"] is not cfg["server_configs"]
    assert not {"group", "config_name", "step"} & set(row)


@pytest.mark.parametrize("cmd", ["MGET", "MSET"])
def test_multikey_command_requires_standalone(cmd):
    cfg = dict(lib.load("commands", "get"), command=cmd, cluster_mode=True)
    with pytest.raises(ValueError, match="span slots.*cluster_mode false"):
        lib.runner("commands").check(cfg, "commands/multi")


@pytest.mark.parametrize(
    "pct,phases", [(0, ["write"]), (100, ["read"]), (75, ["mixed_write", "mixed_read"])]
)
def test_read_write_runs(pct, phases, scenario_context):
    rw = lib.runner("read-write")
    cfg = dict(
        rw.DEFAULTS, clients=4, read_pct=pct, server_configs={"maxmemory": "1gb"}
    )
    ctx = scenario_context(cfg)
    rows = rw.run(cfg, ctx)
    assert ctx.events[0] == "fresh"
    assert [r["test_phase"] for r in rows] == phases
    assert [r["command"] for r in rows] == (
        ["SET", "GET"] if pct == 75 else ["SET" if pct == 0 else "GET"]
    )
    assert all(
        r["test_id"] == r["scenario"] == "read-write" and r["status"] == "success"
        for r in rows
    )
    assert all(
        r["read_pct"] == pct
        and r["total_clients"] == 4
        and r["server_configs"] == cfg["server_configs"]
        for r in rows
    )
    if pct:
        assert "--sequential" in ctx.argvs[0]
        assert all(
            r["populate_keys"] == cfg["keyspace"]
            and r["populate_used_memory_mb"] == 0.002
            for r in rows
        )
    else:
        (measured,) = ctx.argvs
        assert measured[measured.index("-t") + 1] == "SET"
        assert "--sequential" not in measured
        assert "populate_keys" not in rows[0]
    if pct == 75:
        assert ctx.events == [
            "fresh",
            "run",
            "sample",
            "start",
            "start",
            "wait",
            "wait",
            "stop",
        ]
    failures = rw.failed_rows(cfg, ctx, RuntimeError("bad CSV"))
    for success, failure in zip(rows, failures):
        assert failure["status"] == "failed" and failure["error"] == "bad CSV"
        for field in (
            "test_id",
            "test_phase",
            "clients",
            "command",
            *rw.row_fields(cfg),
        ):
            assert success[field] == failure[field]


@pytest.mark.parametrize("ttl", [None, 60])
def test_string_mixed_argv(ttl, scenario_context):
    rw = lib.runner("read-write")
    cfg = dict(
        rw.DEFAULTS, clients=4, read_pct=50, keysize=20, access_pattern={"zipfian": 1}
    )
    if ttl:
        cfg["ttl"] = ttl
    ctx = scenario_context(cfg)
    rows = rw.run(cfg, ctx)
    populate, write, read = ctx.argvs
    assert "--zipfian" not in populate
    assert all(a[a.index("--zipfian") + 1] == "1.0" for a in (write, read))
    if ttl:
        key = "aaaaaaaa__rand_int__"
        assert (
            write[write.index("--") + 1 :]
            == populate[populate.index("--") + 1 :]
            == ["SET", key, "__data__", "EX", "60"]
        )
        assert read[read.index("--") + 1 :] == ["GET", key]
        assert rows[0]["command"] == " ".join(write[write.index("--") + 1 :])
        assert all("--keysize" not in a for a in ctx.argvs)
    else:
        assert all(a[a.index("--keysize") + 1] == "20" for a in ctx.argvs)


@pytest.mark.parametrize("pct", [0, 100, 80])
def test_compound_sides_and_populate(pct, monkeypatch, scenario_context):
    import compound
    from unittest.mock import Mock

    rw = lib.runner("read-write")
    cfg = dict(
        lib.load("read-write", "hash-100k-i10-uniform-80-20"),
        read_pct=pct,
        cpu_allocation={
            "cores_per_server": 1,
            "cores_per_client": 1,
            "clients": ["2", "4"],
        },
    )
    ctx = scenario_context(cfg)
    populate = Mock(side_effect=lambda *args: ctx.events.append("populate"))
    monkeypatch.setattr(compound, "populate", populate)
    rows = rw.run(cfg, ctx)
    assert ctx.events[:2] == ["fresh", "populate"]
    populate.assert_called_once_with(
        ctx, "hash", 10, cfg["item_size"], cfg["keyspace"], 4
    )
    assert ctx.client_cpus == "2"
    commands = [a[a.index("--") + 1] for a in ctx.argvs]
    expected = {0: ["HSET"], 100: ["HGETALL"], 80: ["HSET", "HGETALL"]}[pct]
    assert commands == expected
    assert [r["command"].split()[0] for r in rows] == expected
    assert all(r["datatype"] == "hash" and r["items_per_key"] == 10 for r in rows)
    if pct == 80:
        assert [a[:3] for a in ctx.argvs] == [
            ["taskset", "-c", "2"],
            ["taskset", "-c", "4"],
        ]


@pytest.mark.parametrize(
    "over,field",
    [
        ({"keyspace": None}, "keyspace"),
        (
            {
                "cpu_allocation": {
                    "cores_per_client": 1,
                    "cores_per_server": 1,
                    "clients": None,
                }
            },
            "cpu_allocation.clients",
        ),
    ],
)
def test_load_refuses_null_before_defaults(tmp_path, monkeypatch, over, field):
    configs = tmp_path / "read-write" / "configs"
    configs.mkdir(parents=True)
    (configs / "null.json").write_text(json.dumps(dict(clients=4, read_pct=50, **over)))
    lib.runner("read-write")
    monkeypatch.setattr(lib, "ROOT", tmp_path)
    with pytest.raises(
        ValueError,
        match=f"^read-write/null: {field} is null; leave the field out to use its default$",
    ):
        lib.load("read-write", "null")


@pytest.mark.parametrize("scenario,name", SCENARIO_CONFIGS)
def test_framework_managed_server_setting(scenario, name):
    cfg = dict(lib.load(scenario, name), server_configs={"Daemonize": "yes"})
    with pytest.raises(ValueError, match="'Daemonize' is managed by the framework"):
        lib.runner(scenario).check(cfg, name)


@pytest.mark.parametrize("finish", [True, False])
def test_populate_retries_check_exit_and_key_count(
    scenario_context, monkeypatch, finish
):
    import subprocess
    from unittest.mock import Mock

    rw = lib.runner("read-write")
    cfg = dict(
        rw.DEFAULTS,
        clients=2,
        read_pct=100,
        keyspace=10,
        populate_clients=1,
        populate_retries=2,
    )
    rw.check(cfg, "read-write/retry")
    ctx = scenario_context(cfg)
    ctx.dbsize.side_effect = [10, 7, 10 if finish else 9]
    ctx.run_benchmark = Mock(
        side_effect=[
            subprocess.CalledProcessError(1, "valkey-benchmark"),
            "",
            "",
            "test,rps\nGET,12\n",
        ]
    )
    pause = Mock()
    monkeypatch.setattr(rw.time, "sleep", pause)
    if finish:
        (row,) = rw.run(cfg, ctx)
        assert row["command"] == "GET"
    else:
        with pytest.raises(RuntimeError, match="loaded 9 of 10 keys after 3 attempts"):
            rw.run(cfg, ctx)
    assert ctx.dbsize.call_count == 3
    assert [args.args for args in pause.call_args_list] == [(2,), (2,)]
    populate = [call.args[0] for call in ctx.run_benchmark.call_args_list[:3]]
    assert populate[0] == populate[1] == populate[2]
    argv = populate[0]
    assert argv[argv.index("-c") + 1] == "1"


def test_partial_mixed_launch_reaps_first_client(scenario_context):
    from unittest.mock import Mock

    rw = lib.runner("read-write")
    cfg = dict(rw.DEFAULTS, clients=4, read_pct=50)
    ctx = scenario_context(cfg)
    proc = Mock()
    proc.poll.return_value = None
    ctx.start_benchmark = Mock(side_effect=[proc, OSError("second launch failed")])
    with pytest.raises(OSError, match="second launch failed"):
        rw.run(cfg, ctx)
    proc.kill.assert_called_once_with()
    proc.communicate.assert_called_once_with()


def test_mixed_waits_for_both_and_reports_nonzero_exit(scenario_context):
    from unittest.mock import Mock

    rw = lib.runner("read-write")
    cfg = dict(rw.DEFAULTS, clients=4, read_pct=50)
    ctx = scenario_context(cfg)
    procs = [Mock(returncode=1), Mock(returncode=0)]
    for proc in procs:
        proc.communicate.return_value = ("", "rejected write")
        proc.poll.return_value = proc.returncode
    ctx.start_benchmark = Mock(side_effect=procs)
    with pytest.raises(RuntimeError, match="exited with 1: rejected write"):
        rw.run(cfg, ctx)
    for proc in procs:
        proc.communicate.assert_called_once_with()


def test_context_restart_reuses_launch_arguments_after_failed_flush(scenario_context):
    from unittest.mock import MagicMock, Mock
    from scenarios.context import Context

    ctx = scenario_context(lib.load("read-write", "sampler-smoke-set"))
    ctx.launcher = Mock(
        config={"custom-server-configs": {"maxmemory": "1gb"}}, module_path="module.so"
    )
    ctx.flush = Mock(side_effect=RuntimeError("offline"))
    ctx.client = MagicMock()
    Context.fresh(ctx)
    ctx.launcher.shutdown.assert_called_once_with(False)
    ctx.launcher.launch.assert_called_once_with(
        cluster_mode=False,
        tls_mode=False,
        io_threads=None,
        module_path="module.so",
        config=ctx.launcher.config,
    )
    ctx.client.return_value.__enter__.return_value.ping.assert_called_once_with()


@pytest.mark.parametrize("failure", [None, "start", "stop"])
def test_context_sampling_lifecycle(scenario_context, monkeypatch, failure, caplog):
    from unittest.mock import Mock
    from scenarios.context import Context

    ctx = scenario_context(lib.load("read-write", "sampler-smoke-set"))
    ctx.run = 2
    ctx.per_second_sampling = {"sources": {"disk": {}}, "cpu_range": "3"}
    ctx.server_configs = {"ext-storage-path": "data"}
    sampler = Mock(rows=[{"run": 2}])
    make = Mock(return_value=sampler)
    monkeypatch.setattr("metrics_sampler.MetricsSampler", make)
    if failure:
        getattr(sampler, failure).side_effect = RuntimeError("sampler failure")
    with pytest.raises(ValueError, match="workload error"):
        with Context.sampling(ctx, {"test_id": "read-write", "warmup": 3}):
            raise ValueError("workload error")
    assert make.call_args.kwargs == {
        "host": ctx.host,
        "port": ctx.port,
        "tls_kwargs": {},
        "context": {"test_id": "read-write", "warmup": 3, "run": 2},
        "sources": {"disk": {"path": "data"}},
        "cpu_range": "3",
        "server_local": True,
        "start_delay": 3,
    }
    if failure:
        assert "sampler failure" in caplog.text
    else:
        assert json.loads((ctx.results_dir / "timeseries.jsonl").read_text()) == {
            "run": 2
        }


def test_missing_command_csv_produces_a_failed_row(scenario_context):
    cfg = lib.load("commands", "set")
    ctx = scenario_context(cfg)
    ctx.run_benchmark = lambda argv: "test,rps\nGET,1000\n"
    commands = lib.runner("commands")
    with pytest.raises(RuntimeError, match="No CSV result for SET") as error:
        commands.run(cfg, ctx)
    (row,) = commands.failed_rows(cfg, ctx, error.value)
    assert (row["command"], row["clients"], row["status"]) == (
        "SET",
        cfg["clients"],
        "failed",
    )
    assert (row["test_id"], row["scenario"], row["test_phase"]) == (
        "SET",
        "commands",
        "test",
    )
    assert row["error"] == str(error.value) and "rps" not in row
    assert row["server_configs"] == {} and row["keyspace"] == cfg["keyspace"]


def test_every_shipped_row_has_its_own_comparison_identity(
    scenario_context, monkeypatch
):
    """The comparison tool keys a row by test_id and every field but its command label, so the rows of all
    shipped configs, success and failed alike, each get an identity of their own, and a failed row pairs with
    the success row of its cell."""
    import compound
    from utils.compare_benchmark_results import _scenario_identity

    monkeypatch.setattr(compound, "populate", lambda *a: None)
    success, failed = [], []
    for scenario in lib.scenario_names():
        for name in lib.config_names(scenario):
            cfg = lib.load(scenario, name)
            mod = lib.runner(scenario)
            success += mod.run(cfg, scenario_context(cfg))
            failed += mod.failed_rows(cfg, scenario_context(cfg), "x")

    def identity(row):
        # Measurement and populate readings are not part of a row's identity.
        return _scenario_identity(
            {k: v for k, v in row.items() if not k.startswith("populate_")}
        )

    ids = [identity(r) for r in success]
    assert len(set(ids)) == len(ids)
    assert set(map(identity, failed)) == set(ids) and len(failed) == len(ids)
