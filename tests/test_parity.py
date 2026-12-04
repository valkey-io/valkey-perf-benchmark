"""Compare every paired scenario's client invocations with main's recorded workload."""

import json
from pathlib import Path

from unittest.mock import Mock

import pytest

from utils.cpu_utils import calculate_client_cpu_ranges
from scenarios import lib

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "parity"
# scenario config -> the configs/*.json file that runs the same benchmark, in the file's own order
OLD = {
    ("commands", "set"): "benchmark-configs.json",
    ("commands", "get"): "benchmark-configs.json",
    ("read-write", "sampler-smoke-set"): "sampler-smoke.json",
    ("read-write", "sampler-smoke-get"): "sampler-smoke.json",
    ("read-write", "tiering-4m-zipf-80-20"): "tiering.json",
    ("read-write", "tiering-4m-uniform-80-20"): "tiering.json",
    ("read-write", "tiering-4m-zipf-50-50"): "tiering.json",
    ("read-write", "tiering-4m-zipf-80-20-ttl"): "tiering.json",
    ("read-write", "tiering-500b-zipf-80-20"): "tiering.json",
    ("read-write", "tiering-5kb-zipf-80-20"): "tiering.json",
}


def test_every_pair_is_a_shipped_scenario_config_with_a_fixture():
    shipped = {(s, c) for s in lib.scenario_names() for c in lib.config_names(s)}
    assert set(OLD) <= shipped
    assert {p.relative_to(FIXTURES).as_posix() for p in FIXTURES.rglob("*.json")} == {
        f"{scenario}/{name}.json" for scenario, name in OLD
    }


def normalized(argv):
    """Keep the executable, CPU prefix, flags with their values, and command words."""
    argv = list(argv)
    prefix = argv[:4] if argv[0] == "taskset" else argv[:1]
    flags = argv[len(prefix) :]
    command = []
    if "--" in flags:
        sep = flags.index("--")
        flags, command = flags[:sep], flags[sep + 1 :]
    options = []
    i = 0
    while i < len(flags):
        flag = flags[i]
        i += 1
        value = ""
        if flag not in {"--cluster", "--sequential", "--tls", "--csv"}:
            value = flags[i]
            i += 1
        options.append((flag, "<seed>" if flag == "--seed" else value))
    return prefix, sorted(options), command


@pytest.mark.parametrize("scenario,name", OLD)
def test_scenario_argv_matches_main(
    scenario, name, minimal_client_runner, scenario_context, monkeypatch
):
    cfg = lib.load(scenario, name)
    ctx = scenario_context(cfg)
    lib.runner(scenario).run(cfg, ctx)

    fixture = json.loads((FIXTURES / scenario / f"{name}.json").read_text())
    step = fixture["test_groups"][0]["scenarios"][0]
    runner = minimal_client_runner
    runner.config = fixture
    runner.cluster_mode = fixture["cluster_mode"]
    runner.tls_mode = fixture["tls_mode"]
    runner.benchmark_threads = fixture.get("benchmark-threads")
    runner.valkey_benchmark_path = ctx.benchmark
    runner.cores = fixture.get("client_cpu_range")
    runner.client_cpu_ranges = calculate_client_cpu_ranges(fixture) or []
    # The client CPU pool is sized as main sizes it, one range per process a step starts at once.
    assert ctx.client_cpu_ranges == runner.client_cpu_ranges

    expected = []
    runner._run = lambda command, **kw: expected.append(command)
    runner._count_loaded_keys = lambda: step["keyspacelen"]
    if "populate_with" in step:
        runner._run_populate_with(step, step["populate_with"], 123)
        if runner.client_cpu_ranges and not runner.cores:
            # Main did not pin this populate. v2 uses the config's first client range.
            assert expected[0][0] == ctx.benchmark
            expected[0] = ["taskset", "-c", runner.client_cpu_ranges[0], *expected[0]]
    if step.get("type") == "mixed":
        monkeypatch.setattr(
            "valkey_benchmark.subprocess.Popen",
            lambda argv, **kw: expected.append(argv) or Mock(),
        )
        writes, reads = runner._normalize_mixed_configs(step)
        runner._launch_mixed_processes(writes, reads, [fixture.get("port", 6379)])
    else:
        runner._execute_benchmark_run(step, 123)
    assert list(map(normalized, ctx.argvs)) == list(map(normalized, expected))


@pytest.mark.parametrize(
    "selection,old_file",
    [
        ("commands/basic", "benchmark-configs.json"),
        ("read-write/sampler-smoke", "sampler-smoke.json"),
        ("read-write/tiering", "tiering.json"),
    ],
)
def test_set_order(selection, old_file):
    assert lib.configs_of([selection]) == [
        pair for pair, filename in OLD.items() if filename == old_file
    ]
