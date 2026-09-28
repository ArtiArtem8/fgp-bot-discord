"""SQLite database lifecycle, pragmas, write-transactions, and migrations."""

from __future__ import annotations

import asyncio
import logging
import re
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING

import aiosqlite
from pydantic import TypeAdapter

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

logger = logging.getLogger("Database")

_MIGRATION_PATTERN = re.compile(r"^(?P<version>\d{4})_.*\.sql$")


class Database:
    """Single-process SQLite connection manager with migration support."""

    def __init__(
        self,
        db_path: Path,
        *,
        migrations_dir: Path | None = None,
        busy_timeout_ms: int = 5_000,
    ) -> None:
        """Initialize DB runtime configuration.

        :param Path db_path: SQLite file path.
        :param Path | None migrations_dir: Optional override for migration folder.
        :param int busy_timeout_ms: SQLite busy timeout in milliseconds.
        """
        if busy_timeout_ms < 0:
            msg = "busy_timeout_ms must not be negative"
            raise ValueError(msg)
        self.db_path: Path = db_path
        self.busy_timeout_ms: int = busy_timeout_ms
        self.migrations_dir: Path = (
            migrations_dir or Path(__file__).parent / "migrations"
        )

        self._conn: aiosqlite.Connection | None = None
        self._write_lock: asyncio.Lock = asyncio.Lock()

    async def connect(self) -> None:
        """Open SQLite connection, apply PRAGMAs, and run migrations."""
        if self._conn is not None:
            msg = "Database already connected. Call close() before reconnecting."
            raise RuntimeError(msg)

        await asyncio.to_thread(self.db_path.parent.mkdir, parents=True, exist_ok=True)
        logger.info("Connecting to SQLite: %s", self.db_path)
        self._conn = await aiosqlite.connect(self.db_path, isolation_level=None)
        self._conn.row_factory = aiosqlite.Row

        try:
            _ = await self._migration_state()
            await self._apply_pragmas()
            await self.run_migrations()
        except BaseException:
            await self.close()
            raise

    async def close(self) -> None:
        """Close active connection if present."""
        if self._conn is None:
            logger.debug("Database connection already closed")
            return

        await self._conn.close()
        self._conn = None
        logger.info("Database connection closed")

    @property
    def conn(self) -> aiosqlite.Connection:
        """Return active connection.

        :raises RuntimeError: When called before `connect()`.
        """
        if self._conn is None:
            msg = "Database not connected. Call connect() first."
            raise RuntimeError(msg)
        return self._conn

    async def _apply_pragmas(self) -> None:
        """Apply required SQLite runtime PRAGMAs for bot workload."""
        logger.debug("Applying SQLite PRAGMAs")
        _ = await self.conn.execute("PRAGMA journal_mode = WAL")
        _ = await self.conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        _ = await self.conn.execute("PRAGMA foreign_keys = ON")
        _ = await self.conn.execute("PRAGMA synchronous = NORMAL")
        await self.conn.commit()
        async with self.conn.execute("PRAGMA foreign_keys") as cursor:
            enabled = await cursor.fetchone()
        if enabled is None or enabled[0] != 1:
            msg = "SQLite foreign key enforcement is unavailable"
            raise RuntimeError(msg)

    async def run_migrations(self) -> None:
        """Apply SQL migrations based on `PRAGMA user_version`."""
        available, current_version = await self._migration_state()
        logger.info("Current schema version: %d", current_version)

        pending = [item for item in available if item[0] > current_version]
        if not pending:
            logger.info("No pending migrations")
            return

        for version, file_path in pending:
            sql = await asyncio.to_thread(file_path.read_text, encoding="utf-8")
            start = time.perf_counter()
            logger.info("Applying migration %04d from %s", version, file_path.name)

            async with self._write_lock:
                script = (
                    "BEGIN IMMEDIATE;\n"
                    f"{sql}\n"
                    f"PRAGMA user_version = {version};\n"
                    "COMMIT;\n"
                )
                try:
                    _ = await self.conn.executescript(script)
                except BaseException:
                    await self.conn.rollback()
                    raise

            elapsed_ms = (time.perf_counter() - start) * 1000
            logger.info(
                "Migration %04d applied successfully in %.2fms",
                version,
                elapsed_ms,
            )

        logger.info("Schema migration complete. New version: %d", pending[-1][0])

    async def _migration_state(self) -> tuple[list[tuple[int, Path]], int]:
        """Reject a newer schema before changing pragmas or running application SQL."""
        available = await asyncio.to_thread(self._discover_migrations)
        current_version = await self._get_user_version()

        supported_version = max((version for version, _ in available), default=0)
        if current_version > supported_version:
            msg = (
                f"Database schema {current_version} is newer than supported "
                f"version {supported_version}; use a matching application version"
            )
            raise RuntimeError(msg)

        return available, current_version

    def _discover_migrations(self) -> list[tuple[int, Path]]:
        """List migration SQL files in deterministic ascending order."""
        if not self.migrations_dir.exists():
            msg = f"Migrations directory not found: {self.migrations_dir}"
            raise FileNotFoundError(msg)

        migrations: list[tuple[int, Path]] = []
        for file_path in sorted(self.migrations_dir.glob("*.sql")):
            match = _MIGRATION_PATTERN.match(file_path.name)
            if match is None:
                logger.debug("Skipping non-migration SQL file: %s", file_path.name)
                continue
            migrations.append((int(match.group("version")), file_path))

        versions = [version for version, _ in migrations]
        if len(set(versions)) != len(versions):
            msg = "Duplicate migration version"
            raise ValueError(msg)
        return sorted(migrations, key=lambda item: item[0])

    async def _get_user_version(self) -> int:
        """Return integer `PRAGMA user_version`."""
        async with self.conn.execute("PRAGMA user_version") as cursor:
            row = await cursor.fetchone()
        return (
            TypeAdapter(int).validate_python(row[0], strict=True)
            if row is not None
            else 0
        )

    @asynccontextmanager
    async def read_cursor(self) -> AsyncGenerator[aiosqlite.Cursor]:
        """Keep reads outside another coroutine's uncommitted write transaction."""
        async with self._write_lock, self.conn.cursor() as cursor:
            yield cursor

    @asynccontextmanager
    async def transaction_write(
        self,
        op_name: str = "write",
    ) -> AsyncGenerator[aiosqlite.Connection]:
        """Serialize writes and execute them in `BEGIN IMMEDIATE` transaction."""
        async with self._write_lock:
            started_at = time.perf_counter()
            try:
                _ = await self.conn.execute("BEGIN IMMEDIATE")
                yield self.conn
                await self.conn.commit()
            except BaseException as exc:
                if (
                    isinstance(exc, aiosqlite.OperationalError)
                    and "locked" in str(exc).lower()
                ):
                    logger.warning("Write contention during %s: %s", op_name, exc)
                await self.conn.rollback()
                raise
            logger.debug(
                "Write transaction '%s' committed in %.2fms",
                op_name,
                (time.perf_counter() - started_at) * 1000,
            )
