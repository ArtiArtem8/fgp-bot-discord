"""Explicitly selected storage benchmarks; excluded from the regression suite."""

import asyncio

import pytest

from core.models import FileRecord
from core.repositories import FileRepository
from tests.conftest import AsyncBenchmarkCallable


class TestPerformance:
    """Performance and benchmark tests."""

    @pytest.mark.benchmark
    async def test_bulk_insert_performance(
        self,
        *,
        database: FileRepository,
        sample_file_record: FileRecord,
        async_benchmark: AsyncBenchmarkCallable,
    ) -> None:
        """Benchmark bulk insert of 10k records."""
        iteration_counter = 0
        iterations = 50
        warmup = 1
        batches: list[list[FileRecord]] = []
        for batch_num in range(iterations + warmup):
            records: list[FileRecord] = []
            for i in range(10_000):
                rec = sample_file_record.model_copy()
                rec.file_hash = f"perf_{batch_num}_{i:05d}"
                records.append(rec)
            batches.append(records)

        async def insert_bulk() -> None:
            """Only measure the actual database insert."""
            nonlocal iteration_counter
            await database.insert_file_records(
                batches[iteration_counter % len(batches)]
            )
            iteration_counter += 1

        result = await async_benchmark(
            insert_bulk,
            iterations=iterations,
            warmup=warmup,
        )

        # Assert performance requirements
        assert result.mean_time < 2.0, f"Mean time {result.mean_time:.2f}s exceeds 2s"

        # Verify total count (3 iterations × 10k records)
        all_hashes = await database.get_all_file_hashes()
        assert len(all_hashes) == (iterations + warmup) * 10_000

    @pytest.mark.benchmark
    async def test_single_insert_performance(
        self,
        *,
        database: FileRepository,
        sample_file_record: FileRecord,
        async_benchmark: AsyncBenchmarkCallable,
    ) -> None:
        """Benchmark single record insert."""
        records_pool: list[FileRecord] = []
        iterations = 1600
        warmup = 5
        for i in range(iterations + warmup):
            rec = sample_file_record.model_copy()
            rec.file_hash = f"single_{i}"
            records_pool.append(rec)

        counter = 0

        async def insert_single() -> None:
            nonlocal counter
            await database.insert_file_record(records_pool[counter])
            counter += 1

        result = await async_benchmark(
            insert_single,
            iterations=iterations,
            warmup=warmup,
        )

        # Single insert should be fast
        assert result.mean_time < 0.01, (
            f"Single insert too slow: {result.mean_time * 1000:.2f}ms"
        )

    @pytest.mark.benchmark
    async def test_hash_lookup_performance(
        self,
        *,
        database: FileRepository,
        sample_file_record: FileRecord,
        async_benchmark: AsyncBenchmarkCallable,
    ) -> None:
        """Benchmark hash lookup on populated database."""
        records: list[FileRecord] = []
        for i in range(10_000):
            rec = sample_file_record.model_copy()
            rec.file_hash = f"lookup_test_{i:05d}"
            records.append(rec)
        await database.insert_file_records(records)

        async def lookup() -> None:
            _ = await database.get_file_record_by_hash("lookup_test_05000")

        result = await async_benchmark(
            lookup,
            iterations=4000,
            warmup=100,
        )

        # Hash lookup should be very fast (indexed)
        assert result.mean_time < 0.002, (
            f"Hash lookup too slow: {result.mean_time * 1000:.2f}ms"
        )

    @pytest.mark.benchmark
    async def test_category_query_performance(
        self,
        *,
        database: FileRepository,
        sample_file_record: FileRecord,
        async_benchmark: AsyncBenchmarkCallable,
    ) -> None:
        """Benchmark category-based query performance."""
        # Insert 50k records across both supported categories (once)
        records: list[FileRecord] = []
        for i in range(50_000):
            rec = sample_file_record.model_copy()
            rec.file_hash = f"cat_perf_{i:06d}"
            rec.category = "meme" if i % 2 else "private"
            records.append(rec)

        await database.insert_file_records(records)

        # Benchmark category query (read-only, no conflicts)
        async def query_category() -> None:
            _ = await database.get_count_of_type("meme")

        result = await async_benchmark(
            query_category,
            iterations=8000,
            warmup=5,
        )

        assert result.mean_time < 0.05, (
            f"Category query too slow: {result.mean_time * 1000:.2f}ms"
        )

    @pytest.mark.benchmark
    async def test_unsent_files_query_performance(
        self,
        *,
        database: FileRepository,
        sample_file_record: FileRecord,
        async_benchmark: AsyncBenchmarkCallable,
    ) -> None:
        """Benchmark unsent files query on large dataset."""
        records: list[FileRecord] = []
        for i in range(20_000):
            rec = sample_file_record.model_copy()
            rec.file_hash = f"unsent_{i:06d}"
            rec.category = "meme"
            records.append(rec)

        await database.insert_file_records(records)

        # Benchmark: Pure query
        async def query_unsent() -> None:
            _ = await database.get_unsent_files("guild_123", "meme")

        result = await async_benchmark(
            query_unsent,
            iterations=25,
            warmup=10,
        )

        assert result.mean_time < 0.25, (
            f"Unsent query too slow: {result.mean_time * 1000:.2f}ms"
        )

    @pytest.mark.benchmark
    async def test_update_performance(
        self,
        *,
        database: FileRepository,
        sample_file_record: FileRecord,
        async_benchmark: AsyncBenchmarkCallable,
    ) -> None:
        """Benchmark update operations."""
        # Insert records to update
        records: list[FileRecord] = []
        for i in range(1000):
            rec = sample_file_record.model_copy()
            rec.file_hash = f"update_test_{i:03d}"
            records.append(rec)
        await database.insert_file_records(records)

        counter = 0

        async def update_record() -> None:
            nonlocal counter
            hash_to_update = f"update_test_{counter % 1000:03d}"
            _ = await database.increment_send_count(hash_to_update, f"guild_{counter}")
            counter += 1

        result = await async_benchmark(
            update_record,
            iterations=1500,
            warmup=10,
        )

        assert result.mean_time < 0.01, (
            f"Update too slow: {result.mean_time * 1000:.2f}ms"
        )

    @pytest.mark.benchmark
    @pytest.mark.slow
    async def test_concurrent_operations_performance(
        self,
        *,
        database: FileRepository,
        sample_file_record: FileRecord,
        async_benchmark: AsyncBenchmarkCallable,
    ) -> None:
        """Benchmark concurrent read/write performance."""
        # Insert initial data (once)
        records: list[FileRecord] = []
        for i in range(5000):
            rec = sample_file_record.model_copy()
            rec.file_hash = f"concurrent_{i:05d}"
            records.append(rec)

        iteration = 0

        async def concurrent_ops() -> None:
            """Mix of reads and writes."""
            nonlocal iteration

            async def read_op() -> None:
                _ = await database.get_file_record_by_hash(
                    f"concurrent_{iteration % 5000:05d}"
                )

            async def write_op() -> None:
                # Use different guild_id each time to avoid conflicts
                _ = await database.increment_send_count(
                    f"concurrent_{iteration % 5000:05d}",
                    f"guild_{iteration}",
                )

            _ = await asyncio.gather(
                read_op(),
                read_op(),
                write_op(),
                return_exceptions=False,
            )
            iteration += 1

        result = await async_benchmark(
            concurrent_ops,
            iterations=3000,
            warmup=50,
        )

        assert result.mean_time < 0.01, (
            f"Concurrent ops too slow: {result.mean_time * 1000:.2f}ms"
        )

    @pytest.mark.benchmark
    async def test_data_preparation_overhead(
        self,
        *,
        sample_file_record: FileRecord,
        async_benchmark: AsyncBenchmarkCallable,
    ) -> None:
        """Measure ONLY the data preparation overhead (no database)."""
        iteration = 0

        async def prepare_data() -> int:
            """Just create the records, no database operation."""
            nonlocal iteration
            records: list[FileRecord] = []
            for i in range(10_000):
                rec = sample_file_record.model_copy()
                rec.file_hash = f"overhead_{iteration}_{i:05d}"
                records.append(rec)
            iteration += 1
            # Return to prevent optimization
            return len(records)

        _ = await async_benchmark(
            prepare_data,
            iterations=200,
            warmup=2,
        )
