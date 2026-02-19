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

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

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
        self.db_path = db_path
        self.busy_timeout_ms = busy_timeout_ms
        self.migrations_dir = migrations_dir or Path(__file__).parent / "migrations"

        self._conn: aiosqlite.Connection | None = None
        self._write_lock = asyncio.Lock()

    async def connect(self) -> None:
        """Open SQLite connection, apply PRAGMAs, and run migrations."""
        if self._conn is not None:
            msg = "Database already connected. Call close() before reconnecting."
            raise RuntimeError(msg)

        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        logger.info("Connecting to SQLite: %s", self.db_path)
        self._conn = await aiosqlite.connect(self.db_path)
        self._conn.row_factory = aiosqlite.Row

        await self._apply_pragmas()
        await self.run_migrations()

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
        await self.conn.execute("PRAGMA journal_mode = WAL")
        await self.conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        await self.conn.execute("PRAGMA foreign_keys = ON")
        await self.conn.execute("PRAGMA synchronous = NORMAL")
        await self.conn.commit()

    async def run_migrations(self) -> None:
        """Apply SQL migrations based on `PRAGMA user_version`."""
        available = self._discover_migrations()
        current_version = await self._get_user_version()
        logger.info("Current schema version: %d", current_version)

        pending = [item for item in available if item[0] > current_version]
        if not pending:
            logger.info("No pending migrations")
            return

        for version, file_path in pending:
            sql = file_path.read_text(encoding="utf-8")
            start = time.perf_counter()
            logger.info("Applying migration %04d from %s", version, file_path.name)

            async with self._write_lock:
                script = (
                    "BEGIN IMMEDIATE;\n"
                    f"{sql}\n"
                    f"PRAGMA user_version = {version};\n"
                    "COMMIT;\n"
                )
                await self.conn.executescript(script)

            elapsed_ms = (time.perf_counter() - start) * 1000
            logger.info(
                "Migration %04d applied successfully in %.2fms",
                version,
                elapsed_ms,
            )

        logger.info("Schema migration complete. New version: %d", pending[-1][0])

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

        return sorted(migrations, key=lambda item: item[0])

    async def _get_user_version(self) -> int:
        """Return integer `PRAGMA user_version`."""
        async with self.conn.execute("PRAGMA user_version") as cursor:
            row = await cursor.fetchone()
        return int(row[0]) if row is not None else 0

    @asynccontextmanager
    async def transaction_write(
        self,
        op_name: str = "write",
    ) -> AsyncIterator[aiosqlite.Connection]:
        """Serialize writes and execute them in `BEGIN IMMEDIATE` transaction."""
        async with self._write_lock:
            started_at = time.perf_counter()
            try:
                await self.conn.execute("BEGIN IMMEDIATE")
                yield self.conn
            except Exception as exc:
                if (
                    isinstance(exc, aiosqlite.OperationalError)
                    and "locked" in str(exc).lower()
                ):
                    logger.warning("Write contention during %s: %s", op_name, exc)
                await self.conn.rollback()
                raise
            else:
                await self.conn.commit()
                logger.debug(
                    "Write transaction '%s' committed in %.2fms",
                    op_name,
                    (time.perf_counter() - started_at) * 1000,
                )
