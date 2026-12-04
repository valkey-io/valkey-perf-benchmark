"""Tests for scenarios/lib.py: loading scenario configs and compiling them into run configs."""

import json

import pytest

from benchmark import load_configs, validate_config
from scenarios import lib

SHIPPED = [
    (scenario, name)
    for scenario in lib.scenario_names()
    for name in lib.config_names(scenario)
]


class TestShippedConfigs:
    def test_every_scenario_has_configs(self):
        assert lib.scenario_names() == [
            "commands",
            "read-write",
            "search",
            "set-commands",
        ]
        assert all(lib.config_names(s) for s in lib.scenario_names())

    @pytest.mark.parametrize("scenario, name", SHIPPED)
    def test_compiles_and_validates(self, scenario, name):
        for cfg in load_configs(f"{scenario}/{name}"):
            assert cfg["test_groups"]

    def test_tiering_set_keeps_the_group_numbers(self):
        groups = [
            g["group"]
            for c in load_configs("read-write/@tiering")
            for g in c["test_groups"]
        ]
        assert groups == [1, 2, 3, 4, 5]


class TestLoad:
    def test_unknown_field_is_refused(self, tmp_path, monkeypatch):
        root = tmp_path / "scenarios"
        (root / "x" / "configs").mkdir(parents=True)
        (root / "x" / "run.py").write_text(
            "DEFAULTS = {'a': 1}\nFIELDS = {'b'}\n"
            "def check(cfg, where):\n    pass\n"
            "def vpb_settings(cfg):\n    return {'test_name': cfg['name'], 'gone': None}\n"
            "def vpb_groups(cfg):\n    return [{'group': 1, 'scenarios': [{'id': 'a'}]}]\n"
        )
        (root / "x" / "configs" / "ok.json").write_text('{"b": 2}')
        (root / "x" / "configs" / "bad.json").write_text('{"c": 2}')
        monkeypatch.setattr(lib, "ROOT", root)
        monkeypatch.setattr(lib, "_RUNNERS", {})
        assert lib.load("x", "ok") == {"a": 1, "b": 2, "name": "ok"}
        with pytest.raises(ValueError, match="unknown fields c"):
            lib.load("x", "bad")
        # a None run-level field is left off
        assert lib.run_configs("x/ok") == [
            {
                "test_groups": [{"group": 1, "scenarios": [{"id": "a"}]}],
                "test_name": "ok",
            }
        ]

    def test_unknown_scenario_and_config(self):
        with pytest.raises(ValueError, match="unknown scenario"):
            lib.load("nope", "default")
        with pytest.raises(ValueError, match="has no config"):
            lib.load("commands", "nope")

    def test_config_list_takes_names_and_one_set(self):
        assert lib.config_list("read-write", "@tiering")[0] == [
            "tiering-mixed-4m",
            "tiering-value-sizes",
        ]
        assert lib.config_list("read-write", "@tiering")[1]["name"] == "tiering"
        assert lib.config_list("commands", "arm,default") == (["arm", "default"], None)
        with pytest.raises(ValueError, match="twice"):
            lib.config_list("commands", "arm,arm")

    def test_deep_merge_merges_objects_and_null_deletes(self):
        base = {"a": {"x": 1, "y": 2}, "b": [1], "c": 3}
        assert lib.deep_merge(base, {"a": {"y": 5}, "b": [9], "c": None}) == {
            "a": {"x": 1, "y": 5},
            "b": [9],
        }


class TestRunConfigs:
    def test_a_json_file_is_read_as_it_is(self, tmp_path):
        path = tmp_path / "custom.json"
        path.write_text(json.dumps({"test_name": "x", "test_groups": []}))
        assert lib.run_configs(str(path)) == [{"test_name": "x", "test_groups": []}]
        assert lib.source_configs(str(path)) == {"test_name": "x", "test_groups": []}

    def test_a_value_without_a_scenario_is_refused(self):
        with pytest.raises(ValueError, match="<scenario>/<config>"):
            lib.run_configs("default")

    def test_commands_keeps_its_lists_and_benchmark_py_compiles_groups(self):
        (cfg,) = lib.run_configs("commands/default")
        assert "test_groups" in cfg and cfg["commands"][0] == "SET"
        (source,) = lib.source_configs("commands/default")
        assert "test_groups" not in source
        assert source["benchmark-threads"] == 2

    def test_commands_takes_server_configs(self):
        cfg = lib.deep_merge(
            lib.load("commands", "default"), {"server_configs": {"maxmemory": "4gb"}}
        )
        lib.runner("commands").check(cfg, "commands/default")
        run = lib.vpb_config("commands", cfg)
        assert run["custom-server-configs"] == {"maxmemory": "4gb"}
        validate_config(run)

    def test_set_commands_gives_a_set_matrix_block(self):
        (cfg,) = lib.run_configs("set-commands/smoke")
        assert "test_groups" not in cfg and cfg["set_matrix"]["shapes"]
        validate_config(cfg)
        assert cfg["test_groups"]

    def test_results_name(self):
        assert lib.results_name("search/fts-arm") == "fts-benchmarks-arm.json"
        assert lib.results_name("commands/arm") == "arm"
        assert lib.results_name("configs/custom.json") == "custom.json"


def test_cells_lists_every_scenario_in_run_order():
    cells = lib.cells("read-write", "sampler-smoke")
    assert cells == [
        {"config": "sampler-smoke", "group": 1, "id": "a"},
        {"config": "sampler-smoke", "group": 1, "id": "b"},
    ]


class TestReadWrite:
    BASE = {
        "keyspace": 1000,
        "item_size": 64,
        "pipeline": 1,
        "duration": 10,
        "mix": {"writes": 1, "reads": 3},
        "keysize": 20,
        "groups": [{"group": 7, "description": "g", "cells": [{"id": "x"}]}],
    }

    def _cfg(self, **over):
        cfg = dict(lib.runner("read-write").DEFAULTS)
        cfg.update(self.BASE)
        cfg.update(over)
        lib.runner("read-write").check(cfg, "t")
        return cfg

    def test_mixed_cell_overrides_the_config(self):
        rw = lib.runner("read-write")
        cfg = self._cfg(
            zipfian=1.0,
            groups=[
                {
                    "group": 7,
                    "cells": [
                        {"id": "x"},
                        {
                            "id": "y",
                            "zipfian": None,
                            "item_size": 9,
                            "mix": {"writes": 2, "reads": 2},
                        },
                    ],
                }
            ],
        )
        (g,) = rw.vpb_groups(cfg)
        x, y = g["scenarios"]
        assert g["group"] == 7 and "description" not in g
        assert x["benchmark_args"] == ["--zipfian 1.0", "--keysize 20"]
        assert x["populate_benchmark_args"] == ["--keysize 20"]
        assert x["writes"] == [{"id": "set", "test": "SET", "clients": 1}]
        assert x["reads"] == [{"id": "get", "test": "GET", "clients": 3}]
        assert y["benchmark_args"] == ["--keysize 20"]
        assert y["data_size"] == 9
        assert [c["clients"] for c in y["writes"] + y["reads"]] == [2, 2]
        assert rw.vpb_settings(cfg)["keyspacelen"] == [1000]

    def test_ttl_spells_the_padded_key_out(self):
        rw = lib.runner("read-write")
        (g,) = rw.vpb_groups(self._cfg(ttl=5))
        (s,) = g["scenarios"]
        key = "a" * 8 + "__rand_int__"
        assert s["populate_with"] == f"SET {key} __data__ EX 5"
        assert s["writes"][0]["command"] == s["populate_with"]
        assert s["reads"][0]["command"] == f"GET {key}"
        assert s["benchmark_args"] == [] and "populate_benchmark_args" not in s

    @pytest.mark.parametrize(
        "over, match",
        [
            ({"ttl": 5, "keysize": None}, "ttl needs a keysize"),
            ({"ttl": 5, "keysize": 12}, "ttl needs a keysize"),
            ({"mix": {"writes": 1}}, "mix must be"),
            ({"groups": []}, "groups must be"),
            (
                {"groups": [{"group": 1, "cells": [{"id": "x", "clients": 3}]}]},
                "cell needs",
            ),
            (
                {"groups": [{"group": 1, "cells": [{"description": "no id"}]}]},
                "cell needs",
            ),
            ({"zipfian": 0}, "zipfian must be"),
        ],
    )
    def test_bad_mixed_configs_are_refused(self, over, match):
        with pytest.raises(ValueError, match=match):
            self._cfg(**over)

    def test_mixed_fields_need_mix(self):
        rw = lib.runner("read-write")
        cfg = dict(rw.DEFAULTS, zipfian=1.0)
        with pytest.raises(ValueError, match="zipfian need mix"):
            rw.check(cfg, "t")
