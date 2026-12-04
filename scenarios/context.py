"""Server, client processes and metrics for one scenario config."""

import logging
import platform
import random
import shlex
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path

import valkey

import metrics_sampler
from environment_metadata import collect_environment_metadata
from process_metrics import MetricsProcessor
from utils.git_utils import get_commit_timestamp, resolve_ref
from valkey_benchmark import (
    DEFAULT_TIMEOUT,
    LAZYFREE_WAIT_SECONDS,
    TIMESERIES_FILENAME,
    process_cpus,
    sampling_sources,
)

TLS_ARGS = (
    "--tls",
    "--cert",
    "./tests/tls/valkey.crt",
    "--key",
    "./tests/tls/valkey.key",
    "--cacert",
    "./tests/tls/ca.crt",
)


class Context:
    """What a scenario's run(cfg, ctx) gets from benchmark.py --v2 for one config: the server's address and
    TLS and cluster mode, restart() and flush(), the client CPUs, the valkey-benchmark and valkey-cli paths,
    the metrics processor rows are made with, and the results writer. The scenario does the rest itself.
    """

    def __init__(
        self,
        cfg,
        *,
        host,
        valkey_dir,
        benchmark,
        results_dir,
        commit,
        repository=None,
        launcher=None,
        client_cpu_ranges=None,
        server_cpus=None,
        module_commit=None,
        module_commit_timestamp=None,
    ):
        """Set up the server address, client binaries, CPU ranges and metrics for one config."""
        self.host = host
        self.port = cfg.get("port", 6379)
        self.tls = cfg["tls_mode"]
        self.cluster = cfg["cluster_mode"]
        self.valkey_dir = Path(valkey_dir).resolve()
        self.benchmark = str(Path(benchmark).resolve())
        self.cli = self.valkey_dir / "src" / "valkey-cli"
        self.benchmark_threads = cfg.get("benchmark_threads")
        self.client_cpu_ranges = client_cpu_ranges or []
        self.client_cpus = (
            self.client_cpu_ranges[0]
            if self.client_cpu_ranges
            else cfg.get("client_cpu_range")
        )
        self.cores_per_client = cfg.get("cpu_allocation", {}).get("cores_per_client", 1)
        self.results_dir = results_dir
        self.run = 1
        self.per_second_sampling = cfg.get("per_second_sampling", False)
        self.server_configs = cfg.get("server_configs") or {}
        self.launcher = launcher
        self.io_threads = cfg.get("io_threads")
        self.module = _module_fields(module_commit, module_commit_timestamp)

        sha = resolve_ref(commit, self.valkey_dir)
        self.processor = _processor(
            cfg,
            commit,
            get_commit_timestamp(sha, self.valkey_dir),
            repository,
            collect_environment_metadata(
                benchmark_path=self.benchmark,
                server_cpu_range=server_cpus,
                client_cpu_range=self.client_cpus,
            ),
        )

    @classmethod
    def unstarted(
        cls,
        cfg,
        *,
        valkey_dir,
        results_dir,
        commit,
        repository=None,
        module_commit=None,
        module_commit_timestamp=None,
    ):
        """The context of a config that could not be built or started: enough to write its failed rows,
        with the commit's time when the checkout can still say it."""
        ctx = cls.__new__(cls)
        ctx.results_dir = results_dir
        ctx.run = 1
        ctx.client_cpu_ranges, ctx.client_cpus = [], None
        ctx.module = _module_fields(module_commit, module_commit_timestamp)
        try:
            timestamp = get_commit_timestamp(
                resolve_ref(commit, valkey_dir), valkey_dir
            )
        except Exception:
            timestamp = None
        ctx.processor = _processor(cfg, commit, timestamp, repository, None)
        return ctx

    def _tls_kwargs(self):
        """Return the client's certificate paths and SSL options when TLS is enabled."""
        if not self.tls:
            return {}
        certs = self.valkey_dir / "tests" / "tls"
        if not certs.exists():
            raise FileNotFoundError(f"TLS certificates not found at {certs}")
        return dict(
            ssl=True,
            ssl_certfile=str(certs / "valkey.crt"),
            ssl_keyfile=str(certs / "valkey.key"),
            ssl_ca_certs=str(certs / "ca.crt"),
        )

    def client(self):
        """Create a Valkey client for the run's server."""
        return valkey.Valkey(
            host=self.host,
            port=self.port,
            decode_responses=True,
            socket_connect_timeout=10,
            socket_timeout=300,
            **self._tls_kwargs(),
        )

    def flush(self):
        """Clear every database on the server with a synchronous FLUSHALL."""
        with self.client() as client:
            client.execute_command("FLUSHALL", "SYNC")

    def restart(self):
        """Restart the managed server with its original settings and wait for PING."""
        if self.launcher is None:
            raise RuntimeError("Restart requires a server launcher")
        try:
            self.flush()
        except Exception as error:
            logging.warning(
                "Pre-shutdown flush failed (proceeding with shutdown): %s", error
            )
        self.launcher.shutdown(self.tls)
        self.launcher.launch(
            cluster_mode=self.cluster,
            tls_mode=self.tls,
            io_threads=self.io_threads,
            module_path=self.launcher.module_path,
            config=self.launcher.config,
        )
        deadline = time.monotonic() + DEFAULT_TIMEOUT
        with self.client() as client:
            while True:
                try:
                    client.ping()
                    break
                except valkey.ConnectionError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(1)
            # The relaunched server can load a dump.rdb left in its directory, so it is cleared again.
            client.execute_command("FLUSHALL", "SYNC")

    def fresh(self):
        """Start the run with empty databases by restarting the server this run started."""
        logging.info("Restarting the server before run %d", self.run)
        self.restart()

    def dbsize(self):
        """Return the number of keys in the current database."""
        with self.client() as client:
            return client.dbsize()

    def keys_and_used_memory(self):
        """Wait briefly for pending frees, then read DBSIZE and used_memory."""
        try:
            with self.client() as client:
                deadline = time.monotonic() + LAZYFREE_WAIT_SECONDS
                info = client.info("memory")
                while (
                    int(info.get("lazyfree_pending_objects", 0))
                    and time.monotonic() < deadline
                ):
                    time.sleep(0.1)
                    info = client.info("memory")
                return client.dbsize(), int(info["used_memory"])
        except Exception as error:
            logging.warning("Could not read DBSIZE and used_memory: %s", error)
            return None

    def process_cpus(self, i):
        """Return the CPUs assigned to benchmark process i."""
        if self.client_cpu_ranges:
            return process_cpus(self.client_cpu_ranges, self.cores_per_client, i)
        return self.client_cpus

    def benchmark_argv(self, args, cpus=None, *, seed=None, command=None):
        """Build the valkey-benchmark argv, splitting a trailing command with shell quoting rules."""
        cpus = cpus or self.client_cpus
        argv = ["taskset", "-c", cpus] if cpus else []
        argv.append(self.benchmark)
        if self.tls:
            argv.extend(TLS_ARGS)
        argv.extend(["-h", self.host, "-p", str(self.port)])
        argv.extend(map(str, args))
        if self.benchmark_threads is not None:
            argv.extend(["--threads", str(self.benchmark_threads)])
        if self.cluster:
            argv.append("--cluster")
        argv.extend(
            [
                "--seed",
                str(seed if seed is not None else random.randint(0, 1000000)),
                "--csv",
            ]
        )
        if command:
            argv.extend(["--", *shlex.split(command)])
        return argv

    def run_benchmark(self, argv):
        """Run valkey-benchmark to completion and return its stdout."""
        logging.info("Running: %s", shlex.join(argv))
        result = subprocess.run(
            argv, cwd=self.valkey_dir, check=True, capture_output=True, text=True
        )
        if result.stderr:
            logging.warning("Command stderr: %s", result.stderr)
        return result.stdout

    def start_benchmark(self, argv):
        """Start valkey-benchmark and return the process with stdout and stderr piped."""
        logging.info("Running: %s", shlex.join(argv))
        return subprocess.Popen(
            argv,
            cwd=self.valkey_dir,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    @contextmanager
    def sampling(self, context_row):
        """Collect per-second samples during measurement when enabled and append them to the results."""
        value = self.per_second_sampling
        sampler = None
        if value is True or isinstance(value, dict):
            try:
                options = value if isinstance(value, dict) else {}
                sampler = metrics_sampler.MetricsSampler(
                    host=self.host,
                    port=self.port,
                    tls_kwargs=self._tls_kwargs(),
                    context=dict(context_row, run=self.run),
                    sources=sampling_sources(
                        {
                            "per_second_sampling": value,
                            "custom-server-configs": self.server_configs,
                        }
                    ),
                    cpu_range=options.get("cpu_range"),
                    server_local=True,
                    start_delay=context_row.get("warmup", 0),
                )
                sampler.start()
            except Exception as error:
                logging.warning("Per-second sampling disabled: %s", error)
                sampler = None
        try:
            yield
        finally:
            if sampler is not None:
                try:
                    sampler.stop()
                    metrics_sampler.append_jsonl(
                        self.results_dir / TIMESERIES_FILENAME, sampler.rows
                    )
                except Exception as error:
                    logging.warning("Failed to finalize per-second samples: %s", error)

    def write(self, rows):
        """Write the run's metrics rows to the results directory, with the module revision when given."""
        self.processor.write_metrics(
            self.results_dir, [dict(row, **self.module) for row in rows]
        )


def _module_fields(commit, timestamp):
    """The module revision fields a row records, each only when it was given."""
    fields = dict(module_commit=commit, module_commit_timestamp=timestamp)
    return {k: v for k, v in fields.items() if v}


def _processor(cfg, commit, timestamp, repository, environment):
    """The metrics processor a config's rows are made with."""
    return MetricsProcessor(
        commit,
        cfg["cluster_mode"],
        cfg["tls_mode"],
        timestamp,
        cfg.get("io_threads"),
        cfg.get("benchmark_threads"),
        platform.machine(),
        repository,
        environment_metadata=environment,
    )
