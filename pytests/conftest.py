"""Shared fixtures for the PySpark compatibility suite.

The suite talks to the server only through the public PySpark Connect client, so every test
documents a piece of Spark behaviour as the client sees it. A failing test is a gap.

Server selection:
  * ``SPARK_REMOTE=sc://host:port``  use an already running server.
  * otherwise the server binary (``SCDF_BIN``, default ``target/debug/spark-connect-datafusion``)
    is started on a free port for the whole session and stopped afterwards.

Results of every test are written to ``pytests/reports/results.json`` (see
``scripts/gap_report.py``).
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

# pyspark-client >= 4.3 imports pyspark.testing.sqlutils while checking dependencies, which
# calls sys.exit() when no Spark distribution is found. The value is never used for Connect.
os.environ.setdefault("SPARK_HOME", "/nonexistent-spark-home")
os.environ.setdefault("PYARROW_IGNORE_TIMEZONE", "1")

import pytest  # noqa: E402

CRATE_DIR = Path(__file__).resolve().parent.parent
REPORT_DIR = Path(__file__).resolve().parent / "reports"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_for_port(port: int, proc: subprocess.Popen, timeout: float = 60.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early with code {proc.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"server did not listen on port {port} within {timeout}s")


@pytest.fixture(scope="session")
def remote_url():
    url = os.environ.get("SPARK_REMOTE")
    if url:
        yield url
        return

    import pyspark

    binary = Path(os.environ.get("SCDF_BIN", CRATE_DIR / "target/debug/spark-connect-datafusion"))
    if not binary.exists():
        pytest.exit(f"server binary not found: {binary} (run `cargo build` or set SCDF_BIN)", 2)
    port = _free_port()
    REPORT_DIR.mkdir(exist_ok=True)
    log = open(REPORT_DIR / "server.log", "w")
    version = os.environ.get("SCDF_SPARK_VERSION", pyspark.__version__)
    proc = subprocess.Popen(
        [str(binary), "--port", str(port), "--spark-version", version],
        stdout=log,
        stderr=subprocess.STDOUT,
        env={**os.environ, "RUST_LOG": os.environ.get("RUST_LOG", "info")},
    )
    try:
        _wait_for_port(port, proc)
        yield f"sc://127.0.0.1:{port}"
    finally:
        proc.terminate()
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()


@pytest.fixture(scope="session")
def spark(remote_url):
    from pyspark.sql import SparkSession

    session = SparkSession.builder.remote(remote_url).getOrCreate()
    yield session
    try:
        session.stop()
    except Exception:
        pass


@pytest.fixture
def one(spark):
    """A one-row DataFrame that does not depend on ``spark.range``."""
    return spark.createDataFrame([(1,)], "x int")


@pytest.fixture
def people(spark):
    return spark.createDataFrame(
        [
            (1, "alice", 34, "eng", 100.0),
            (2, "bob", 45, "eng", 80.0),
            (3, "carol", 29, "ops", 120.0),
            (4, "dave", None, "ops", None),
            (5, "eve", 51, "hr", 90.0),
        ],
        "id int, name string, age int, dept string, salary double",
    )


@pytest.fixture
def tmp_dir(tmp_path):
    return str(tmp_path)


def rows(df):
    """Collects a DataFrame into a list of plain tuples."""
    return [tuple(r) for r in df.collect()]


def sorted_rows(df):
    return sorted(rows(df), key=lambda r: tuple((x is None, str(x)) for x in r))


# ---------------------------------------------------------------------------------------------
# Result collection for the gap report.
# ---------------------------------------------------------------------------------------------

_RESULTS: list[dict] = []


def _first_line(text: str) -> str:
    for line in text.splitlines():
        line = line.strip()
        if line and not line.startswith("JVM stacktrace"):
            return line[:400]
    return ""


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    outcome = yield
    report = outcome.get_result()
    if report.when != "call" and not (report.when == "setup" and report.outcome != "passed"):
        return
    entry = {
        "nodeid": item.nodeid,
        "module": item.module.__name__ if item.module else "",
        "area": item.module.__name__.removeprefix("test_") if item.module else "",
        "name": item.name,
        "outcome": report.outcome,
        "duration": round(report.duration, 3),
        "markers": sorted({m.name for m in item.iter_markers()} - {"parametrize"}),
    }
    if hasattr(report, "wasxfail"):
        entry["outcome"] = "xfail" if report.skipped else "xpass"
    if call.excinfo is not None and report.outcome != "passed":
        exc = call.excinfo.value
        entry["error_type"] = type(exc).__name__
        entry["error"] = _first_line(str(exc)) or _first_line(call.excinfo.exconly())
        cond = getattr(exc, "getCondition", None)
        if callable(cond):
            try:
                entry["error_condition"] = cond()
            except Exception:
                pass
    _RESULTS.append(entry)


def pytest_sessionfinish(session, exitstatus):
    if not _RESULTS:
        return
    REPORT_DIR.mkdir(exist_ok=True)
    out = REPORT_DIR / "results.json"
    import pyspark

    out.write_text(
        json.dumps(
            {
                "pyspark_version": pyspark.__version__,
                "python": sys.version.split()[0],
                "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
                "results": _RESULTS,
            },
            indent=1,
        )
    )


def pytest_configure(config):
    config.addinivalue_line(
        "markers", "unsupported: feature documented as unsupported; test checks a clean error"
    )
    config.addinivalue_line("markers", "tpch: TPC-H queries over parquet data (slow; needs TPCH_DATA)")
