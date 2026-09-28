"""Shared pytest fixtures, builders, and benchmark helpers."""

from __future__ import annotations

import hashlib
import statistics
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol, TypedDict, Unpack, override

import pytest
import pytest_asyncio
from _pytest.config import Config
from _pytest.terminal import TerminalReporter

from core.db import Database
from core.models import FileConversion, FileRecord
from core.repositories import FileRepository

_FAST_BENCHMARK_THRESHOLD = 0.001
_MEDIUM_BENCHMARK_THRESHOLD = 0.01
_SLOW_BENCHMARK_THRESHOLD = 0.1


class FileRecordOverrides(TypedDict, total=False):
    """Overrides accepted by the shared file-record builder."""

    file_path: Path
    file_hash: str
    file_size: int
    converted_path: Path | None
    converted_hash: str | None
    converted_size: int | None
    category: str
    created_at: datetime


@pytest.fixture(name="test_db_path")
def test_db_path_fixture(*, tmp_path: Path) -> Path:
    """Provide a temporary database path."""
    return tmp_path / "test.db"


@pytest_asyncio.fixture(name="database")
async def database_fixture(test_db_path: Path) -> AsyncGenerator[FileRepository, None]:
    """Provide a connected file repository instance."""
    db = Database(test_db_path)
    await db.connect()
    try:
        yield FileRepository(db)
    finally:
        await db.close()


@pytest.fixture(name="file_record_factory")
def file_record_factory_fixture() -> Callable[..., FileRecord]:
    """Build [`FileRecord`](core/models/file_record.py) instances for tests."""

    def build(**overrides: Unpack[FileRecordOverrides]) -> FileRecord:
        """Create a file record with deterministic defaults and typed overrides."""
        file_path = overrides.get("file_path", Path("original/doge.png"))
        file_hash = overrides.get(
            "file_hash",
            hashlib.sha256(str(file_path).encode()).hexdigest(),
        )
        created_at = overrides.get("created_at", datetime.now(UTC))

        conversion = None
        if overrides.get("converted_path") is not None:
            conversion = FileConversion.model_validate(
                {
                    "file_path": overrides.get("converted_path"),
                    "file_hash": overrides.get("converted_hash"),
                    "file_size": overrides.get("converted_size"),
                }
            )
        return FileRecord(
            file_path=file_path,
            file_hash=file_hash,
            file_size=overrides.get("file_size", 12_345),
            conversion=conversion,
            category=overrides.get("category", "meme"),
            created_at=created_at,
        )

    return build


@pytest.fixture(name="sample_file_record")
def sample_file_record_fixture(
    file_record_factory: Callable[..., FileRecord],
) -> FileRecord:
    """Provide a representative file record for repository tests."""
    return file_record_factory()


@dataclass(slots=True)
# The record exposes raw samples and derived statistics used by reporting.
# pylint: disable-next=too-many-instance-attributes
class BenchmarkResult:
    """Container for benchmark results with formatted output."""

    name: str
    min_time: float
    max_time: float
    mean_time: float
    median_time: float
    std_dev: float
    iterations: int
    times: list[float]
    ops_per_sec: float = field(init=False)
    q1: float = field(init=False)
    q3: float = field(init=False)
    iqr: float = field(init=False)
    outliers: int = field(init=False)

    def __post_init__(self) -> None:
        """Initialize derived benchmark statistics from raw timing samples."""
        self.ops_per_sec = 1 / self.mean_time if self.mean_time > 0 else 0

        sorted_times = sorted(self.times)
        count = len(sorted_times)
        q1_idx = count // 4
        q3_idx = (3 * count) // 4
        self.q1 = sorted_times[q1_idx]
        self.q3 = sorted_times[q3_idx]
        self.iqr = self.q3 - self.q1

        lower_bound = self.q1 - 1.5 * self.iqr
        upper_bound = self.q3 + 1.5 * self.iqr
        self.outliers = sum(
            1
            for measured_time in self.times
            if measured_time < lower_bound or measured_time > upper_bound
        )

    @override
    def __str__(self) -> str:
        """Format benchmark results for display."""
        return (
            f"\n{'=' * 70}\n"
            f"Benchmark: {self.name}\n"
            f"{'-' * 70}\n"
            f"Iterations:  {self.iterations}\n"
            f"Min Time:    {self.min_time * 1000:.2f} ms\n"
            f"Max Time:    {self.max_time * 1000:.2f} ms\n"
            f"Mean Time:   {self.mean_time * 1000:.2f} ms\n"
            f"Median Time: {self.median_time * 1000:.2f} ms\n"
            f"Std Dev:     {self.std_dev * 1000:.2f} ms\n"
            f"{'=' * 70}"
        )


_benchmark_results: list[BenchmarkResult] = []


# A callable protocol describes exactly one invocation contract.
# pylint: disable-next=too-few-public-methods
class AsyncBenchmarkCallable(Protocol):
    """Callable interface returned by the async benchmark fixture."""

    async def __call__(
        self,
        func: Callable[..., Awaitable[object]],
        /,
        *args: object,
        iterations: int = 5,
        warmup: int = 1,
        **kwargs: object,
    ) -> BenchmarkResult:
        """Benchmark an async callable with optional arguments."""
        ...


def pytest_terminal_summary(
    terminalreporter: TerminalReporter,
    exitstatus: int,
    config: Config,
) -> None:
    """Add benchmark summary output to the pytest terminal report."""
    del exitstatus, config

    if not _benchmark_results:
        return

    terminalreporter.section("Benchmark Results")
    terminalreporter.write_line("")
    terminalreporter.write_line("=" * 150)

    header = (
        f"{'Name':<40} {'Min (ms)':>10} {'Max (ms)':>10} {'Mean (ms)':>11} "
        f"{'StdDev (ms)':>12} {'Median (ms)':>12} {'IQR (ms)':>10} "
        f"{'Outliers':>10} {'OPS':>12} {'Rounds':>8}"
    )
    terminalreporter.write_line(header)
    terminalreporter.write_line("-" * 150)

    for result in sorted(
        _benchmark_results,
        key=lambda benchmark: benchmark.mean_time,
    ):
        if result.mean_time < _FAST_BENCHMARK_THRESHOLD:
            color = "green"
        elif result.mean_time < _MEDIUM_BENCHMARK_THRESHOLD:
            color = "blue"
        elif result.mean_time < _SLOW_BENCHMARK_THRESHOLD:
            color = "yellow"
        else:
            color = "red"

        row = (
            f"{result.name:<40} "
            f"{result.min_time * 1000:>10.2f} "
            f"{result.max_time * 1000:>10.2f} "
            f"{result.mean_time * 1000:>11.2f} "
            f"{result.std_dev * 1000:>12.2f} "
            f"{result.median_time * 1000:>12.2f} "
            f"{result.iqr * 1000:>10.2f} "
            f"{result.outliers:>10} "
            f"{result.ops_per_sec:>12.2f} "
            f"{result.iterations:>8}"
        )
        terminalreporter.write_line(row, **{color: True})

    terminalreporter.write_line("=" * 150)
    terminalreporter.write_line("")
    terminalreporter.write_line("Legend:")
    terminalreporter.write_line("  IQR: Interquartile Range (Q3 - Q1)")
    terminalreporter.write_line("  Outliers: Values outside 1.5 * IQR from Q1/Q3")
    terminalreporter.write_line("  OPS: Operations Per Second (1 / Mean)")
    terminalreporter.write_line("  Rounds: Number of iterations")
    terminalreporter.write_line("")


@pytest.fixture(name="async_benchmark")
def async_benchmark_fixture(
    request: pytest.FixtureRequest,
) -> AsyncBenchmarkCallable:
    """Benchmark async callables and collect aggregate timing statistics."""

    async def benchmark(
        func: Callable[..., Awaitable[object]],
        /,
        *args: object,
        iterations: int = 5,
        warmup: int = 1,
        **kwargs: object,
    ) -> BenchmarkResult:
        """Benchmark an async callable.

        :param func: Async function to benchmark.
        :param iterations: Number of measured iterations.
        :param warmup: Number of unmeasured warmup runs.
        :param args: Positional arguments for the function.
        :param kwargs: Keyword arguments for the function.
        :return: Calculated benchmark statistics.
        """
        if iterations <= 0 or warmup < 0:
            msg = "Invalid benchmark iteration counts"
            raise ValueError(msg)
        for _ in range(warmup):
            _ = await func(*args, **kwargs)

        times: list[float] = []
        for _ in range(iterations):
            start = time.perf_counter()
            _ = await func(*args, **kwargs)
            times.append(time.perf_counter() - start)

        # pytest 9.1 leaves FixtureRequest.node's return unannotated; narrow at runtime.
        node = request.node  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        if not isinstance(node, pytest.Item):
            msg = "Benchmarks require a test item"
            raise TypeError(msg)
        test_name = node.name

        result = BenchmarkResult(
            name=test_name,
            min_time=min(times),
            max_time=max(times),
            mean_time=statistics.fmean(times),
            median_time=statistics.median(times),
            std_dev=statistics.pstdev(times),
            iterations=iterations,
            times=times,
        )
        _benchmark_results.append(result)
        return result

    return benchmark
