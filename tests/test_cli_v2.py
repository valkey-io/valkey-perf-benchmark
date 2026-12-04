"""With --v2 benchmark.py is the new CLI; without it, it picks main's parser and never loads scenarios.

Main's own tests cover the path without --v2.
"""

import contextlib
import io
import json
import logging
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
MINIMAL_CONFIG = [
    {
        "test_name": "no-suffix",
        "test_groups": [{"group": 1, "scenarios": [{"id": "a", "test": "SET"}]}],
    }
]
# The tiering set's configs, one cell each, in the order configs/tiering.json ran them.
TIERING_CONFIGS = [
    "tiering-4m-zipf-80-20",
    "tiering-4m-uniform-80-20",
    "tiering-4m-zipf-50-50",
    "tiering-4m-zipf-80-20-ttl",
    "tiering-500b-zipf-80-20",
    "tiering-5kb-zipf-80-20",
]


def run_cli(module, argv, tmp: Path, fail=None) -> dict:
    """One command line against one benchmark.py: what it printed, how it ended, and what it asked to run.
    Nothing is built or benchmarked: the run itself is replaced by a record of its arguments.
    """
    runs = []

    from unittest.mock import patch
    from scenarios import lib, context

    written = []
    patches = contextlib.ExitStack()

    def record_scenario(scenario, cfg, ctx):
        call = {
            "scenario": scenario,
            "config_name": f"{scenario}/{cfg['name']}",
            "run": ctx.run,
            "commit_id": ctx.processor.commit_id,
        }
        runs.append(call)
        if fail == (scenario, cfg["name"], ctx.run):
            raise RuntimeError("benchmark failed")
        return [call]

    def context_write(ctx, rows):
        written.extend(rows)

    if "--v2" in argv:
        for scenario in lib.scenario_names():
            patches.enter_context(
                patch.object(
                    lib.runner(scenario),
                    "run",
                    lambda cfg, ctx, s=scenario: record_scenario(s, cfg, ctx),
                )
            )
        prepare = patches.enter_context(patch.object(module, "_v2_build"))
        cleanup = patches.enter_context(patch.object(module, "_v2_cleanup"))
        launcher = patches.enter_context(patch.object(module, "ServerLauncher"))
        patches.enter_context(
            patch.object(
                module, "_benchmark_path", return_value=str(tmp / "valkey-benchmark")
            )
        )
        patches.enter_context(
            patch.object(context, "resolve_ref", side_effect=lambda ref, path: ref)
        )
        patches.enter_context(
            patch.object(context, "get_commit_timestamp", return_value="timestamp")
        )
        patches.enter_context(
            patch.object(context, "collect_environment_metadata", return_value={})
        )
        patches.enter_context(patch.object(context.Context, "write", context_write))
        patches.enter_context(
            patch.object(
                module,
                "ClientRunner",
                side_effect=AssertionError("v2 constructed ClientRunner"),
            )
        )
        patches.enter_context(
            patch.object(
                module,
                "run_benchmark_matrix",
                side_effect=AssertionError("v2 used the legacy runner"),
            )
        )
    else:
        patches.enter_context(
            patch.object(
                module,
                "run_benchmark_matrix",
                side_effect=lambda **kwargs: runs.append(kwargs),
            )
        )

    out, err = io.StringIO(), io.StringIO()
    code, exception = 0, None
    real_argv = sys.argv
    # The run gets the root logger as a plain script has it, with no handler, so what it logs before its own
    # logging is set up reaches the captured stderr here as it does under pytest.
    root = logging.getLogger()
    outer_handlers = root.handlers[:]
    for handler in outer_handlers:
        root.removeHandler(handler)
    (tmp / "results").mkdir(parents=True, exist_ok=True)
    sys.argv = [
        "benchmark.py",
        *argv,
        "--results-dir",
        str(tmp / "results"),
    ]
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            module.main()
    except SystemExit as stop:
        code = stop.code or 0
    except Exception as error:  # a command line that ended in a traceback
        code, exception = 1, f"{type(error).__name__}: {error}"
    finally:
        sys.argv = real_argv
        patches.close()
        for handler in root.handlers[:]:  # it logged into the capture above
            handler.close()
            root.removeHandler(handler)
        for handler in outer_handlers:
            root.addHandler(handler)

    def seen(text: str) -> str:
        # A log line's time differs on every run, so it is recorded as {time}.
        text = re.sub(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}", "{time}", text)
        return text.replace(str(tmp), "{tmp}")

    return {
        "argv": list(argv),
        "exit": code,
        "exception": seen(exception) if exception else None,
        "stdout": seen(out.getvalue()),
        "stderr": seen(err.getvalue()),
        "runs": runs,
        "written": written,
        **(
            {
                "prepare": prepare.call_args_list,
                "cleanup": cleanup.call_args_list,
                "launcher": launcher,
            }
            if "--v2" in argv
            else {}
        ),
    }


# Runs main() without --v2 in a fresh interpreter, so no other test has imported scenarios yet.
WITHOUT_V2 = """
import json, sys

import benchmark

parsers = []
legacy, v2 = benchmark._legacy_parser, benchmark._v2_parser
benchmark._legacy_parser = lambda: parsers.append("legacy") or legacy()
benchmark._v2_parser = lambda: parsers.append("v2") or v2()
runs, calls = [], []
benchmark.run_benchmark_matrix = lambda **kwargs: runs.append(sorted(kwargs)) or calls.append(kwargs)
sys.argv = ["benchmark.py", "--config", sys.argv[1], "--results-dir", sys.argv[2]]
benchmark.main()
loaded = sorted(m for m in sys.modules if m in ("scenarios", "compound") or m.startswith("scenarios."))

# The client runner of that run, with the client alone against a running server, stopped once it is made.
class Made(Exception):
    pass

def client_runner(**kwargs):
    runner.append(sorted(kwargs))
    raise Made

runner = []
benchmark.ClientRunner = client_runner
run = calls[0]
args, cfg = run["args"], dict(run["cfg"], cluster_mode=False, tls_mode=False)
args.use_running_server, args.mode, args.valkey_benchmark_path = True, "client", "valkey-benchmark"
exec_config = {"cfg": cfg, "io_threads": None, "config_set": None, "profiling_set": None, "config_suffix": ""}
try:
    benchmark._execute_benchmark_run(
        exec_config, args, args.results_dir, args.results_dir, run["commit_id"], None, "x86_64", None
    )
except Made:
    pass
print(json.dumps({"parsers": parsers, "runs": runs, "scenarios": loaded, "runner": runner}))
"""
# The arguments main() has always passed a run.
MAINS_RUN_ARGUMENTS = [
    "args",
    "cfg",
    "commit_id",
    "config_name",
    "module_commit",
    "module_commit_timestamp",
    "module_path",
]
# The arguments main() has always made its client runner with: no record_groups and no cell_fields.
MAINS_RUNNER_ARGUMENTS = sorted(
    [
        "commit_id",
        "config",
        "cluster_mode",
        "tls_mode",
        "target_ip",
        "results_dir",
        "valkey_path",
        "cores",
        "io_threads",
        "valkey_benchmark_path",
        "benchmark_threads",
        "runs",
        "server_launcher",
        "architecture",
        "repository",
        "config_name",
        "module_commit",
        "module_commit_timestamp",
    ]
)


@pytest.mark.parametrize(
    "config",
    [
        MINIMAL_CONFIG,
        # A server setting a --v2 config refuses as a cell field's still runs from a file without --v2.
        [dict(MINIMAL_CONFIG[0], **{"custom-server-configs": {"io-threads": 4}})],
    ],
)
def test_without_v2_it_parses_with_mains_parser_and_never_imports_scenarios(
    tmp_path, config
):
    cfg = tmp_path / "run.json"
    cfg.write_text(json.dumps(config))
    done = subprocess.run(
        [sys.executable, "-c", WITHOUT_V2, str(cfg), str(tmp_path / "results")],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert done.returncode == 0, done.stderr
    got = json.loads(done.stdout.splitlines()[-1])
    # Main's arguments only, to the run and to its client runner, so the run records no groups change and no
    # cell fields, and a valkey_benchmark.py without record_groups still runs.
    assert got == {
        "parsers": ["legacy"],
        "runs": [MAINS_RUN_ARGUMENTS],
        "scenarios": [],
        "runner": [MAINS_RUNNER_ARGUMENTS],
    }
    assert "record_groups" not in got["runner"][0]


@pytest.mark.parametrize(
    "flags, modes", [([], [True, False]), (["--cluster-mode-filter", "false"], [False])]
)
def test_without_v2_a_cluster_mode_list_and_the_filter_run_as_on_main(
    tmp_path, flags, modes
):
    """A config file's cluster_mode list runs each value, and --cluster-mode-filter picks one, as on main:
    only a --v2 scenario config refuses the list."""
    import benchmark

    path = tmp_path / "run.json"
    path.write_text(json.dumps([dict(MINIMAL_CONFIG[0], cluster_mode=[True, False])]))
    got = run_cli(benchmark, ["--config", str(path), *flags], tmp_path)
    assert got["exit"] == 0 and got["exception"] is None
    (cfg,) = benchmark.load_configs(str(path))
    assert cfg["cluster_mode"] == [True, False]
    args = benchmark.parse_args(["--config", str(path), *flags])
    assert [
        run["cluster_mode"] for run in benchmark._iterate_execution_configs(cfg, args)
    ] == modes


class TestTheNewInterface:
    """Under --v2 the flags keep their names, --scenarios selects scenarios, configs and sets, and a value
    it cannot use is a message and exit 2 instead of a traceback."""

    def _options(self):
        from benchmark import _v2_parser

        return {
            option: action
            for action in _v2_parser()._actions
            for option in action.option_strings
        }

    def test_its_flags_are_the_old_names_plus_v2_without_groups_or_config(self):
        from benchmark import _legacy_parser

        old = {o for a in _legacy_parser()._actions for o in a.option_strings}
        assert set(self._options()) == old - {
            "--groups",
            "--config",
            "--cluster-mode-filter",
        } | {"--v2"}

    def test_only_scenarios_changes_meaning(self):
        from benchmark import _legacy_parser

        old = {o: a for a in _legacy_parser()._actions for o in a.option_strings}
        changed = {
            o
            for o, a in self._options().items()
            if o in old and (a.help, a.metavar) != (old[o].help, old[o].metavar)
        }
        assert changed == {"--scenarios"}

    @pytest.mark.parametrize(
        "flag",
        [
            "--scenario-config",
            "--set",
            "--steps",
            "--groups",
            "--config",
            "--cluster-mode-filter",
        ],
    )
    def test_the_parallel_flags_groups_and_config_do_not_exist(self, tmp_path, flag):
        import benchmark

        got = run_cli(benchmark, ["--v2", flag, "commands/set"], tmp_path)
        assert got["exit"] == 2
        assert f"Unrecognized arguments: {flag}" in got["stderr"]

    def test_a_set_runs_its_configs_in_order(self, tmp_path):
        import benchmark

        got = run_cli(
            benchmark, ["--v2", "--scenarios", "read-write/tiering"], tmp_path
        )
        assert [r["config_name"] for r in got["runs"]] == [
            f"read-write/{name}" for name in TIERING_CONFIGS
        ]

    def test_a_scenario_runs_all_its_configs(self, tmp_path):
        import benchmark
        from scenarios import lib

        got = run_cli(benchmark, ["--v2", "--scenarios", "read-write"], tmp_path)
        assert [r["config_name"] for r in got["runs"]] == [
            f"read-write/{name}" for name in lib.config_names("read-write")
        ]

    def test_entries_mix_and_run_in_the_order_given(self, tmp_path):
        import benchmark

        got = run_cli(
            benchmark,
            ["--v2", "--scenarios", "read-write/tiering,commands/basic"],
            tmp_path,
        )
        assert [r["config_name"] for r in got["runs"]] == [
            f"read-write/{name}" for name in TIERING_CONFIGS
        ] + ["commands/set", "commands/get"]

    @pytest.mark.parametrize(
        "argv, message",
        [
            (
                ["--scenarios", "commands/set", "--runs", "0"],
                "--runs must be a positive integer",
            ),
            (
                ["--scenarios", "commands/set", "--use-running-server"],
                "--use-running-server does not run under --v2",
            ),
            (
                ["--scenarios", "commands/set", "--module-path", "unknown.so"],
                "--module <name> required",
            ),
            (
                [
                    "--scenarios",
                    "commands/set",
                    "--module",
                    "test",
                    "--module-path",
                    "unknown.so",
                ],
                "Module binary not found",
            ),
            ([], "--v2 runs what --scenarios selects, so it needs --scenarios"),
            (["--scenarios", ""], "--scenarios names what to run"),
            (["--scenarios", "commands,"], "--scenarios takes a comma-separated list"),
            (["--scenarios", "commands/nope"], "commands has no config or set 'nope'"),
            (["--scenarios", "nope"], "unknown scenario 'nope'"),
            (["--scenarios", "nope/tiering"], "unknown scenario 'nope'"),
        ],
    )
    def test_a_value_it_cannot_use_is_a_message_and_exit_2(
        self, tmp_path, argv, message
    ):
        import benchmark

        got = run_cli(benchmark, ["--v2", *argv], tmp_path)
        assert got["exit"] == 2 and got["exception"] is None
        (line,) = got["stderr"].strip().splitlines()
        assert line.startswith("ERROR: ")
        assert message in got["stderr"]

    @pytest.mark.parametrize(
        "path, entry",
        [
            (
                "configs/tiering-5kb-zipf-80-20.json",
                "read-write/tiering-5kb-zipf-80-20",
            ),
            ("sets/tiering.json", "read-write/tiering"),
        ],
    )
    def test_a_json_syntax_error_names_the_file_and_exits_2(
        self, tmp_path, monkeypatch, path, entry
    ):
        import shutil

        import benchmark
        from scenarios import lib

        root = tmp_path / "scenarios"
        shutil.copytree(lib.ROOT, root)
        broken = root / "read-write" / path
        text = broken.read_text().rstrip()
        assert text.endswith("}")
        broken.write_text(text[:-1].rstrip() + ",\n}\n")  # a trailing comma
        monkeypatch.setattr(lib, "ROOT", root)

        got = run_cli(benchmark, ["--v2", "--scenarios", entry], tmp_path)
        assert got["exit"] == 2 and got["exception"] is None
        assert got["stderr"].startswith(
            f"ERROR: {entry}: Expecting property name enclosed in double quotes: line "
        )

    @pytest.mark.parametrize(
        "drop, over, message",
        [
            (
                "read_pct",
                {},
                "read-write/sampler-smoke-set: a config is one cell, so it sets read_pct",
            ),
            (
                None,
                {"io_threads": [1, 4]},
                "read-write/sampler-smoke-set: a config is one cell, so io_threads is one "
                "number, not a list",
            ),
            (
                None,
                {"cluster_mode": [True, False]},
                "read-write/sampler-smoke-set: a config is one cell, so cluster_mode is one "
                "value, not a list",
            ),
        ],
    )
    def test_a_read_write_config_of_more_than_one_cell_exits_2(
        self, tmp_path, monkeypatch, drop, over, message
    ):
        import shutil

        import benchmark
        from scenarios import lib

        root = tmp_path / "scenarios"
        shutil.copytree(lib.ROOT, root)
        path = root / "read-write" / "configs" / "sampler-smoke-set.json"
        doc = dict(json.loads(path.read_text()), **over)
        doc.pop(drop, None)
        path.write_text(json.dumps(doc))
        monkeypatch.setattr(lib, "ROOT", root)

        got = run_cli(
            benchmark, ["--v2", "--scenarios", "read-write/sampler-smoke"], tmp_path
        )
        assert got["exit"] == 2 and got["exception"] is None and not got["runs"]
        assert got["stderr"].startswith(f"ERROR: {message}")

    @pytest.mark.parametrize(
        "field, value",
        [
            ("command", ["SET", "GET"]),
            ("data_size", [16]),
            ("io_threads", [1, 4]),
            ("cluster_mode", [True, False]),
        ],
    )
    def test_a_commands_config_of_more_than_one_cell_exits_2(
        self, tmp_path, monkeypatch, field, value
    ):
        import shutil

        import benchmark
        from scenarios import lib

        root = tmp_path / "scenarios"
        shutil.copytree(lib.ROOT, root)
        path = root / "commands" / "configs" / "get.json"
        path.write_text(
            json.dumps(dict(json.loads(path.read_text()), **{field: value}))
        )
        monkeypatch.setattr(lib, "ROOT", root)

        got = run_cli(benchmark, ["--v2", "--scenarios", "commands/basic"], tmp_path)
        assert got["exit"] == 2 and got["exception"] is None and not got["runs"]
        assert got["stderr"].strip() == (
            f"ERROR: commands/get: a config is one cell, so {field} is one value, not a "
            f"list: each {field} value is its own config"
        )

    @pytest.mark.parametrize(
        "scenario, name", [("commands", "get"), ("read-write", "sampler-smoke-set")]
    )
    @pytest.mark.parametrize(
        "key, field",
        [("io-threads", "io_threads"), ("cluster-enabled", "cluster_mode")],
    )
    def test_a_server_setting_of_a_cell_field_exits_2(
        self, tmp_path, monkeypatch, scenario, name, key, field
    ):
        import shutil

        import benchmark
        from scenarios import lib

        root = tmp_path / "scenarios"
        shutil.copytree(lib.ROOT, root)
        path = root / scenario / "configs" / f"{name}.json"
        doc = json.loads(path.read_text())
        doc["server_configs"] = {key: 4 if key == "io-threads" else "yes"}
        path.write_text(json.dumps(doc))
        monkeypatch.setattr(lib, "ROOT", root)

        got = run_cli(
            benchmark, ["--v2", "--scenarios", f"{scenario}/{name}"], tmp_path
        )
        assert got["exit"] == 2 and got["exception"] is None and not got["runs"]
        assert got["stderr"].strip() == (
            f"ERROR: {scenario}/{name}: server_configs.{key}: set {field} instead"
        )

    @pytest.mark.parametrize(
        "name, over, message",
        [
            (
                "sampler-smoke-set",
                {"write": "SET"},
                "datatype picks the commands, so a config sets no write",
            ),
            (
                "sampler-smoke-get",
                {"read": "GET"},
                "datatype picks the commands, so a config sets no read",
            ),
            (
                "hash-100k-i10-uniform-80-20",
                {"write": "HSET"},
                "datatype picks the commands, so a config sets no write",
            ),
            (
                "hash-100k-i10-uniform-80-20",
                {"items_per_key": None},
                "datatype hash needs items_per_key, a positive integer",
            ),
            (
                "sampler-smoke-set",
                {"items_per_key": 10},
                "items_per_key is the items in each key of a compound",
            ),
        ],
    )
    def test_a_read_write_command_or_datatype_error_exits_2(
        self, tmp_path, monkeypatch, name, over, message
    ):
        import shutil

        import benchmark
        from scenarios import lib

        root = tmp_path / "scenarios"
        shutil.copytree(lib.ROOT, root)
        path = root / "read-write" / "configs" / f"{name}.json"
        doc = {
            k: v
            for k, v in dict(json.loads(path.read_text()), **over).items()
            if v is not None
        }
        path.write_text(json.dumps(doc))
        monkeypatch.setattr(lib, "ROOT", root)

        got = run_cli(
            benchmark, ["--v2", "--scenarios", f"read-write/{name}"], tmp_path
        )
        assert got["exit"] == 2 and got["exception"] is None and not got["runs"]
        (line,) = got["stderr"].strip().splitlines()
        assert line.startswith(f"ERROR: read-write/{name}: {message}")

    @pytest.mark.parametrize(
        "scenario, name, over, message",
        [
            (
                "read-write",
                "sampler-smoke-set",
                {"test_name": ""},
                "test_name must be a non-empty string",
            ),
            (
                "read-write",
                "sampler-smoke-set",
                {"port": 70000},
                "port must be an integer from 1 to 65535",
            ),
            (
                "read-write",
                "sampler-smoke-set",
                {"duration": 1.5},
                "duration must be a positive integer",
            ),
            (
                "read-write",
                "sampler-smoke-set",
                {"cpu_allocation": {"cores_per_server": 8}},
                "cpu_allocation.cores_per_client must be a positive integer",
            ),
            (
                "read-write",
                "sampler-smoke-set",
                {"build_args": ["nope"]},
                "'build_args' entry 'nope' must have the form NAME=value",
            ),
            (
                "read-write",
                "sampler-smoke-set",
                {"per_second_sampling": 1},
                "'per_second_sampling' must be a boolean or an object",
            ),
            (
                "read-write",
                "sampler-smoke-set",
                {"server_configs": {"maxmemory": ["1gb"]}},
                "server_configs.maxmemory must be a string or a number",
            ),
            (
                "read-write",
                "sampler-smoke-set",
                {"restart_before": True},
                "every config starts from a fresh server",
            ),
            (
                "read-write",
                "sampler-smoke-set",
                {"duration": None},
                "duration is null; leave the field out to use its default",
            ),
            # Both the run and the listing validate the config before using it.
            (
                "read-write",
                "sampler-smoke-set",
                {"server_configs": {"bind": "0.0.0.0"}},
                "server_configs: 'bind' is managed by the framework",
            ),
            (
                "read-write",
                "sampler-smoke-set",
                {
                    "cpu_allocation": {
                        "cores_per_server": 2,
                        "cores_per_client": 2,
                        "servers": ["0-1"],
                        "clients": ["1-2"],
                    }
                },
                "cpu_allocation 'servers' and 'clients' overlap on cores: [1]",
            ),
            (
                "commands",
                "get",
                {"benchmark_threads": True},
                "benchmark_threads must be a positive integer",
            ),
            (
                "commands",
                "get",
                {"duration": 1.5},
                "duration must be a positive integer",
            ),
            (
                "commands",
                "get",
                {"server_cpu_range": 3},
                "'server_cpu_range' must be a string",
            ),
            (
                "commands",
                "get",
                {"client_cpu_range": "a-b"},
                "Invalid client_cpu_range",
            ),
        ],
    )
    def test_a_bad_run_field_exits_2_and_is_not_listed(
        self, tmp_path, monkeypatch, capsys, scenario, name, over, message
    ):
        """Every run-level value the run would refuse or misread is one ERROR line naming the config and the
        field, and the cells listing refuses it with the same message."""
        import shutil

        import benchmark
        from scenarios import lib

        root = tmp_path / "scenarios"
        shutil.copytree(lib.ROOT, root)
        path = root / scenario / "configs" / f"{name}.json"
        path.write_text(json.dumps(dict(json.loads(path.read_text()), **over)))
        monkeypatch.setattr(lib, "ROOT", root)

        got = run_cli(
            benchmark, ["--v2", "--scenarios", f"{scenario}/{name}"], tmp_path
        )
        assert got["exit"] == 2 and got["exception"] is None and not got["runs"]
        (line,) = got["stderr"].strip().splitlines()
        assert line.startswith(f"ERROR: {scenario}/{name}: {message}")
        capsys.readouterr()
        assert lib.main(["cells", "--scenarios", f"{scenario}/{name}"]) == 2
        (line,) = capsys.readouterr().err.strip().splitlines()
        assert line.startswith(f"ERROR: {scenario}/{name}: {message}")

    def test_the_old_flags_still_work_under_it(self, tmp_path):
        import benchmark

        got = run_cli(
            benchmark,
            ["--v2", "--scenarios", "commands/set", "--commits", "HEAD"],
            tmp_path,
        )
        assert got["exit"] == 0
        assert [r["commit_id"] for r in got["runs"]] == ["HEAD"]


def test_run_order_repetitions_failures_and_cleanup(tmp_path):
    import benchmark

    got = run_cli(
        benchmark,
        [
            "--v2",
            "--scenarios",
            "read-write/tiering-4m-zipf-80-20,commands/set",
            "--runs",
            "2",
            "--commits",
            "primary",
            "--baseline",
            "base",
        ],
        tmp_path,
        fail=("read-write", "tiering-4m-zipf-80-20", 1),
    )
    assert got["exit"] == 1 and got["exception"] is None
    assert [(r["commit_id"], r["scenario"], r["run"]) for r in got["runs"]] == [
        (commit, scenario, n)
        for commit in ("primary", "base")
        for scenario in ("read-write", "commands")
        for n in (1, 2)
    ]
    assert len(got["prepare"]) == len(got["cleanup"]) == 4
    launcher = got["launcher"]
    assert launcher.call_count == launcher.return_value.shutdown.call_count == 4
    assert launcher.call_args_list[0].kwargs["cores"] == "0-7"
    config = launcher.return_value.launch.call_args_list[0].kwargs["config"]
    assert config["server_cpu_ranges"] == ["0-7"]
    assert config["custom-server-configs"]["maxmemory"] == "1gb"

    failed = [r for r in got["written"] if r.get("status") == "failed"]
    assert [r["test_phase"] for r in failed] == ["mixed_write", "mixed_read"] * 2
    assert [r["clients"] for r in failed] == [40, 160] * 2
    assert all(r["error"] == "benchmark failed" and "rps" not in r for r in failed)
    assert len(got["written"]) == 10
