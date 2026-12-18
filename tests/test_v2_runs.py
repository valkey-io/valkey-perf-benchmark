"""How benchmark.py --v2 builds, starts, stops and checks each config, and what its rows record."""

import json
import shutil
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest

import benchmark
from scenarios import context, lib


@pytest.fixture
def v2(tmp_path, monkeypatch):
    """Run benchmark.py --v2 with the build, server, valkey-benchmark and scenario runs recorded, not run."""
    monkeypatch.setattr(benchmark, "init_logging", lambda *a, **k: None)
    monkeypatch.setattr(context, "resolve_ref", lambda ref, path: ref)
    monkeypatch.setattr(context, "get_commit_timestamp", lambda sha, path: "time")
    monkeypatch.setattr(context, "collect_environment_metadata", lambda **kw: {})
    written, runs, builders = [], [], []
    monkeypatch.setattr(
        context.MetricsProcessor,
        "write_metrics",
        lambda self, results_dir, rows: written.extend(rows),
    )

    def builder(**kwargs):
        made = Mock(
            commit_id=kwargs["commit_id"],
            tls_mode=kwargs["tls_mode"],
            build_args=list(kwargs["build_args"]),
            valkey_dir=Path(kwargs["valkey_path"]),
        )
        builders.append(made)
        return made

    monkeypatch.setattr(benchmark, "ServerBuilder", Mock(side_effect=builder))
    launcher = Mock()
    launcher_class = Mock(return_value=launcher)
    monkeypatch.setattr(benchmark, "ServerLauncher", launcher_class)
    bench = Mock(return_value=str(tmp_path / "valkey-benchmark"))
    monkeypatch.setattr(benchmark, "_benchmark_path", bench)

    def record(scenario):
        def run(cfg, ctx):
            runs.append((scenario, cfg["name"], ctx.run))
            return [{"scenario": scenario, "run": ctx.run}]

        return run

    for scenario in lib.scenario_names():
        monkeypatch.setattr(lib.runner(scenario), "run", record(scenario))

    def call(*argv):
        args = benchmark.parse_args(
            ["--v2", *argv, "--results-dir", str(tmp_path / "results")]
        )
        return benchmark._run_v2(args)

    return SimpleNamespace(
        call=call,
        written=written,
        runs=runs,
        builders=builders,
        launcher=launcher,
        launcher_class=launcher_class,
        benchmark_path=bench,
    )


@pytest.fixture
def configs(tmp_path, monkeypatch):
    """Write a config into a copy of the scenarios tree and select it from there."""
    root = tmp_path / "scenarios"
    shutil.copytree(lib.ROOT, root)
    monkeypatch.setattr(lib, "ROOT", root)

    def write(scenario, name, base, **over):
        doc = json.loads((root / scenario / "configs" / f"{base}.json").read_text())
        doc.update(over)
        (root / scenario / "configs" / f"{name}.json").write_text(json.dumps(doc))
        return f"{scenario}/{name}"

    return write


class TestCleanup:
    def test_a_cloned_checkout_is_removed_and_only_the_launched_server_stopped(
        self, v2, tmp_path, monkeypatch
    ):
        # Without --valkey-path the checkout is ../valkey_<commit>, which this run clones and removes.
        (tmp_path / "cwd").mkdir()
        monkeypatch.chdir(tmp_path / "cwd")
        (tmp_path / "valkey_HEAD").mkdir()
        code = v2.call("--scenarios", "commands/set", "--commits", "HEAD")
        assert code == 0
        (made,) = v2.builders
        made.terminate_valkey.assert_not_called()
        made.terminate_and_clean_valkey.assert_not_called()
        assert not made.valkey_dir.exists()
        v2.launcher.shutdown.assert_called_once_with(False)


class TestAConfigThatCannotStart:
    @pytest.mark.parametrize("step", ["build", "benchmark", "launch"])
    def test_writes_failed_rows_for_each_run_and_the_next_config_runs(
        self, v2, tmp_path, step
    ):
        error = RuntimeError(f"{step} failed")
        if step == "build":
            built = []
            real = benchmark.ServerBuilder.side_effect

            def failing(**kwargs):
                made = real(**kwargs)
                if not built:
                    made.build.side_effect = error
                built.append(made)
                return made

            benchmark.ServerBuilder.side_effect = failing
        elif step == "benchmark":
            v2.benchmark_path.side_effect = [error, str(tmp_path / "vb")]
        else:
            v2.launcher.launch.side_effect = [error, None]
        code = v2.call(
            "--scenarios",
            "commands/basic",
            "--runs",
            "2",
            "--valkey-path",
            str(tmp_path),
        )
        assert code == 1
        assert v2.runs == [("commands", "get", 1), ("commands", "get", 2)]
        failed = [r for r in v2.written if r.get("status") == "failed"]
        assert [(r["test_id"], r["error"]) for r in failed] == [
            ("SET", f"{step} failed")
        ] * 2
        assert [r["run"] for r in v2.written if "run" in r] == [1, 2]
        # The failed config's launcher never started, so only the second config's server is stopped.
        assert v2.launcher.shutdown.call_count == 1

    def test_a_server_that_cannot_be_stopped_fails_the_config(self, v2, tmp_path):
        v2.launcher.shutdown.side_effect = RuntimeError("still running")
        code = v2.call("--scenarios", "commands/set", "--valkey-path", str(tmp_path))
        assert code == 1


class TestServerChecks:
    def test_a_port_other_than_6379_is_refused_when_benchmark_starts_the_server(
        self, v2, configs, capsys
    ):
        name = configs("read-write", "p6380", "sampler-smoke-set", port=6380)
        assert v2.call("--scenarios", name) == 2
        err = capsys.readouterr().err.strip()
        assert err.startswith(f"ERROR: {name}: port is 6380, but the server")
        assert not v2.runs

    def test_mode_client_is_refused_and_mode_both_runs(self, v2, capsys):
        assert v2.call("--scenarios", "commands/set", "--mode", "client") == 2
        assert capsys.readouterr().err.strip() == (
            "ERROR: --mode client does not run under --v2, "
            "a --v2 run starts its own server"
        )
        assert not v2.runs and not v2.builders
        assert v2.call("--scenarios", "commands/set", "--mode", "both") == 0
        assert v2.runs == [("commands", "set", 1)]

    def test_use_running_server_is_refused(self, v2, capsys):
        flags = ["--use-running-server", "--valkey-path", "."]
        assert v2.call("--scenarios", "commands/set", *flags) == 2
        assert capsys.readouterr().err.strip() == (
            "ERROR: --use-running-server does not run under --v2, "
            "a --v2 run starts its own server"
        )
        assert not v2.runs and not v2.builders
        v2.launcher.launch.assert_not_called()

    def test_a_target_ip_of_another_host_is_refused(self, v2, monkeypatch, capsys):
        import metrics_sampler

        monkeypatch.setattr(metrics_sampler, "is_local_address", lambda h: h != "x")
        assert v2.call("--scenarios", "commands/set", "--target-ip", "x") == 2
        assert capsys.readouterr().err.strip() == (
            "ERROR: --target-ip x is not an address of this host, "
            "a --v2 run starts its own server"
        )
        assert not v2.runs and not v2.builders
        assert v2.call("--scenarios", "commands/set", "--target-ip", "local") == 0
        assert v2.launcher_class.call_args.kwargs["target_ip"] == "local"

    def test_a_missing_valkey_benchmark_path_is_refused_before_anything_runs(
        self, v2, tmp_path, capsys
    ):
        missing = tmp_path / "nope"
        code = v2.call(
            "--scenarios", "commands/set", "--valkey-benchmark-path", str(missing)
        )
        assert code == 2
        assert capsys.readouterr().err.strip() == (
            f"ERROR: --valkey-benchmark-path {missing} is not an executable file"
        )
        assert not v2.runs and not v2.builders


class TestBuilds:
    def test_each_config_builds_its_own_options_once(self, v2, configs, tmp_path):
        tiering = "read-write/tiering-4m-zipf-80-20"
        code = v2.call(
            "--scenarios",
            f"commands/set,{tiering},read-write/tiering-4m-zipf-50-50",
            "--valkey-path",
            str(tmp_path),
        )
        assert code == 0
        called = [m.build.called for m in v2.builders]
        # set builds plain, the first tiering config rebuilds with ext storage, the second is that build.
        assert called == [True, True, False]
        assert v2.builders[1].build_args == ["BUILD_EXT_STORAGE=yes"]

    def test_valkey_benchmark_is_built_with_tls_when_any_config_uses_it(
        self, v2, configs, tmp_path
    ):
        name = configs("commands", "tls", "set", tls_mode=True)
        assert v2.call("--scenarios", f"commands/get,{name}") == 0
        assert [c.args[2] for c in v2.benchmark_path.call_args_list] == [True, True]


class TestRows:
    def test_module_revision_is_on_every_row(self, v2, tmp_path):
        code = v2.call(
            "--scenarios",
            "commands/set",
            "--valkey-path",
            str(tmp_path),
            "--module-commit",
            "abc123",
            "--module-commit-timestamp",
            "2026-12-01T00:00:00Z",
        )
        assert code == 0
        (row,) = v2.written
        assert row["module_commit"] == "abc123"
        assert row["module_commit_timestamp"] == "2026-12-01T00:00:00Z"

    def test_without_module_flags_rows_have_no_module_fields(self, v2, tmp_path):
        assert (
            v2.call("--scenarios", "commands/set", "--valkey-path", str(tmp_path)) == 0
        )
        (row,) = v2.written
        assert not {"module_commit", "module_commit_timestamp"} & set(row)

    def test_each_side_of_a_mixed_row_records_its_own_cpus(self, scenario_context):
        cfg = lib.load("read-write", "tiering-4m-zipf-80-20")
        ctx = scenario_context(cfg)
        rows = lib.runner("read-write").run(cfg, ctx)
        assert [r["env_client_cpu_range"] for r in rows] == ["8-31", "32-55"]
        failed = lib.runner("read-write").failed_rows(cfg, ctx, RuntimeError("x"))
        assert [r["env_client_cpu_range"] for r in failed] == ["8-31", "32-55"]


def test_restart_clears_what_the_relaunched_server_loaded(scenario_context):
    """A relaunched server can load a dump.rdb, so restart flushes it once it answers PING."""
    ctx = scenario_context(lib.load("read-write", "sampler-smoke-set"))
    ctx.launcher = Mock(config={}, module_path=None)
    ctx.flush = Mock()
    ctx.client = MagicMock()
    context.Context.restart(ctx)
    client = ctx.client.return_value.__enter__.return_value
    assert [c[0] for c in client.method_calls] == ["ping", "execute_command"]
    client.execute_command.assert_called_once_with("FLUSHALL", "SYNC")


class TestLoadChecks:
    def test_server_configs_keys_are_lowercased(self, configs):
        name = configs(
            "read-write",
            "upper",
            "sampler-smoke-set",
            server_configs={"MAXMEMORY-POLICY": "noeviction"},
        )
        cfg = lib.load(*name.split("/"))
        assert cfg["server_configs"] == {"maxmemory-policy": "noeviction"}

    def test_a_server_setting_given_twice_is_refused(self, configs):
        name = configs(
            "read-write",
            "twice",
            "sampler-smoke-set",
            server_configs={"maxmemory": "1gb", "MaxMemory": "2gb"},
        )
        with pytest.raises(ValueError, match="server_configs sets maxmemory twice"):
            lib.load(*name.split("/"))

    def test_derived_client_cpus_cannot_overlap_the_server(self, configs):
        name = configs(
            "read-write",
            "overlap",
            "sampler-smoke-set",
            cpu_allocation={
                "cores_per_server": 2,
                "cores_per_client": 2,
                "servers": ["2-3"],
            },
        )
        with pytest.raises(ValueError, match="share CPUs 2, 3"):
            lib.load(*name.split("/"))

    @pytest.mark.parametrize("command", ["SISMEMBER", "ZSCORE", "ZRANGE"])
    def test_a_command_without_a_benchmark_test_is_refused(self, command):
        cfg = dict(lib.load("commands", "get"), command=command)
        with pytest.raises(ValueError, match=f"unsupported command: {command}"):
            lib.runner("commands").check(cfg, "commands/x")

    def test_lrange_runs_one_test(self, scenario_context):
        cfg = dict(lib.load("commands", "get"), command="LRANGE")
        ctx = scenario_context(cfg)
        argvs = []
        # valkey-benchmark names the test LRANGE_100 in its CSV.
        ctx.run_benchmark = lambda argv: argvs.append(argv) or (
            'test,rps\n"LRANGE_100 (first 100 elements)",1000\n'
        )
        (row,) = lib.runner("commands").run(cfg, ctx)
        assert row["command"] == "LRANGE_100 (first 100 elements)"
        populate, measured = argvs
        assert populate[populate.index("-t") + 1] == "LPUSH"
        assert measured[measured.index("-t") + 1] == "lrange_100"

    @pytest.mark.parametrize("warmup", [0.5, 1.0, -1, True])
    def test_warmup_is_whole_seconds(self, warmup):
        cfg = dict(lib.load("commands", "get"), warmup=warmup)
        with pytest.raises(ValueError, match="whole number of seconds"):
            lib.runner("commands").check(cfg, "commands/x")

    @pytest.mark.parametrize("alpha", [float("inf"), 10**401])
    def test_a_zipfian_alpha_is_finite(self, alpha):
        cfg = dict(
            lib.load("read-write", "tiering-4m-zipf-80-20"),
            access_pattern={"zipfian": alpha},
        )
        with pytest.raises(ValueError, match="positive, finite alpha"):
            lib.runner("read-write").check(cfg, "read-write/x")
