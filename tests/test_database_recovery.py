"""Exercise transaction recovery using real, isolated SQLite databases."""

import asyncio
from pathlib import Path

import aiosqlite
import pytest

from core.db import Database


async def test_cancelled_write_rolls_back_and_connection_is_reusable(
    *,
    tmp_path: Path,
) -> None:
    """Cancellation leaves neither partial writes nor an open transaction."""
    db = Database(tmp_path / "test.db")
    await db.connect()
    try:
        # The cancellation must originate inside an active write transaction.
        with pytest.raises(asyncio.CancelledError):  # noqa: PT012
            async with db.transaction_write() as conn:
                _ = await conn.execute("CREATE TABLE cancelled(value INTEGER)")
                raise asyncio.CancelledError
        assert not db.conn.in_transaction
        async with db.transaction_write() as conn:
            _ = await conn.execute("CREATE TABLE cancelled(value INTEGER)")
    finally:
        await db.close()


async def test_failed_migration_closes_connection_and_can_retry(
    *, tmp_path: Path
) -> None:
    """Migration failure rolls back both DDL and version and releases resources."""
    migrations = tmp_path / "migrations"
    migrations.mkdir()
    script = migrations / "0001_test.sql"
    _ = script.write_text(
        "CREATE TABLE example(value INTEGER); INVALID SQL;", encoding="utf-8"
    )
    db = Database(tmp_path / "test.db", migrations_dir=migrations)
    try:
        with pytest.raises(aiosqlite.OperationalError):
            await db.connect()
        with pytest.raises(RuntimeError, match="not connected"):
            _ = db.conn
        _ = script.write_text("CREATE TABLE example(value INTEGER);", encoding="utf-8")
        await db.connect()
        async with db.conn.execute("PRAGMA user_version") as cursor:
            row = await cursor.fetchone()
        assert row is not None
        assert row[0] == 1
    finally:
        await db.close()


async def test_failed_commit_rolls_back(*, tmp_path: Path) -> None:
    """A deferred foreign-key violation at commit must not poison the connection."""
    db = Database(tmp_path / "test.db")
    await db.connect()
    try:
        async with db.transaction_write() as conn:
            _ = await conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
            _ = await conn.execute(
                """CREATE TABLE child(
                    id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)"""
            )
        with pytest.raises(aiosqlite.IntegrityError):
            async with db.transaction_write() as conn:
                _ = await conn.execute("INSERT INTO child VALUES(1)")
        assert not db.conn.in_transaction
        async with db.transaction_write() as conn:
            _ = await conn.execute("INSERT INTO parent VALUES(1)")
    finally:
        await db.close()
