"""Repository for file metadata persistence backed by shared Database."""

from __future__ import annotations

import logging
from datetime import datetime
from typing import TYPE_CHECKING

import aiosqlite
from pydantic import TypeAdapter

from core.models import FileRecord
from core.repositories.media_paths import MediaPaths

if TYPE_CHECKING:
    from collections.abc import Iterable
    from pathlib import Path

    from core.db import Database

logger = logging.getLogger("FileRepository")
_TEXT_ADAPTER = TypeAdapter(str)
_COUNT_ADAPTER = TypeAdapter(int)
_DATE_ADAPTER = TypeAdapter(datetime)
_FILE_RECORDS_ADAPTER = TypeAdapter[list[FileRecord]](list[FileRecord])


class FileRepository:
    """Repository for file tracking and guild usage counters."""

    def __init__(self, database: Database, *, paths: MediaPaths | None = None) -> None:
        """Bind repository to initialized database infrastructure.

        :param Database database: Shared database manager.
        """
        self.database: Database = database
        self.paths: MediaPaths = paths or MediaPaths()

    @property
    def conn(self) -> aiosqlite.Connection:
        """Expose active connection for read operations and diagnostics."""
        return self.database.conn

    async def insert_file_record(self, file_record: FileRecord) -> None:
        """Insert a new file record into the file_tracking table.

        Guild delivery counters are stored separately in guild_file_usage.

        :param file_record: The FileRecord object containing the
            data to be inserted into the database.
        :type file_record: FileRecord
        """
        sql = """
            INSERT INTO file_tracking (
                file_hash,
                file_path,
                file_size,
                converted_path,
                converted_hash,
                converted_size,
                category,
                created_at
            )
            VALUES (
                :file_hash,
                :file_path,
                :file_size,
                :converted_path,
                :converted_hash,
                :converted_size,
                :category,
                :created_at
            )
        """
        values = self._serialize_insert_record(file_record)
        async with self.database.transaction_write("insert_file_record") as conn:
            _ = await conn.execute(sql, values)

    async def insert_file_records(self, file_records: Iterable[FileRecord]) -> None:
        """Insert multiple file records into the file_tracking table.

        The whole batch commits in one transaction; duplicate hashes fail the batch.

        :param file_records: Records consumed once before starting the transaction.
        """
        data_to_insert = [self._serialize_insert_record(rec) for rec in file_records]
        if not data_to_insert:
            return

        sql = """
            INSERT INTO file_tracking (
                file_hash,
                file_path,
                file_size,
                converted_path,
                converted_hash,
                converted_size,
                category,
                created_at
            )
            VALUES (
                :file_hash,
                :file_path,
                :file_size,
                :converted_path,
                :converted_hash,
                :converted_size,
                :category,
                :created_at
            )
        """

        async with self.database.transaction_write("insert_file_records") as conn:
            _ = await conn.executemany(sql, data_to_insert)

    def _serialize_insert_record(
        self,
        file_record: FileRecord,
    ) -> dict[str, str | int | None]:
        """Serialize insert payload while keeping legacy guild_usage untouched."""
        return {
            "file_hash": file_record.file_hash,
            "file_path": self.paths.encode(file_record.file_path),
            "file_size": file_record.file_size,
            "converted_path": (
                self.paths.encode(file_record.converted_path)
                if file_record.converted_path is not None
                else None
            ),
            "converted_hash": file_record.converted_hash,
            "converted_size": file_record.converted_size,
            "category": file_record.category,
            "created_at": file_record.created_at.isoformat(),
        }

    def _row_to_file_record(self, row: aiosqlite.Row) -> FileRecord:
        """Validate a single record read from storage."""
        return FileRecord.model_validate(self._record_fields(row))

    def _record_fields(self, row: aiosqlite.Row) -> dict[str, object]:
        """Parse SQLite's text representations before strict domain validation."""
        row_dict: dict[str, object] = dict(row)
        _ = row_dict.pop("guild_usage", None)  # Legacy snapshot is not live usage.
        row_dict["file_path"] = self.paths.decode(
            _TEXT_ADAPTER.validate_python(row_dict["file_path"], strict=True)
        )
        row_dict["created_at"] = _DATE_ADAPTER.validate_python(
            _TEXT_ADAPTER.validate_python(row_dict["created_at"], strict=True)
        )
        path = row_dict.pop("converted_path")
        digest = row_dict.pop("converted_hash")
        size = row_dict.pop("converted_size")
        if path is not None or digest is not None or size is not None:
            row_dict["conversion"] = {
                "file_path": self.paths.decode(
                    _TEXT_ADAPTER.validate_python(path, strict=True)
                ),
                "file_hash": digest,
                "file_size": size,
            }
        return row_dict

    async def get_file_record_by_hash(self, file_hash: str) -> FileRecord | None:
        """Get a file record from the database by file hash or its converted version.

        :param file_hash: The file hash of the file record to retrieve.
        :type file_hash: str
        :return: The file record if found, otherwise None.
        :rtype: FileRecord | None
        """
        sql = (
            """SELECT * FROM file_tracking WHERE file_hash = ? OR converted_hash = ?"""
        )
        async with self.database.read_cursor() as cursor:
            _ = await cursor.execute(sql, (file_hash, file_hash))
            row = await cursor.fetchone()
            if row is None:
                return None
            return self._row_to_file_record(row)

    async def increment_send_count(
        self,
        file_hash: str,
        guild_id: str,
    ) -> FileRecord | None:
        """Increment the send count and update the last sent timestamp.

        :param file_hash: The file hash of the file record to update.
        :type file_hash: str
        :param guild_id: The guild ID associated with the file record.
        :type guild_id: str
        :return: The updated file record if successful, otherwise None.
        :rtype: FileRecord | None
        """
        upsert_sql = """
            INSERT INTO guild_file_usage(file_hash, guild_id, send_count, last_sent)
            SELECT file_hash, ?, 1, CURRENT_TIMESTAMP
            FROM file_tracking
            WHERE file_hash = ?
            ON CONFLICT(file_hash, guild_id)
            DO UPDATE SET
                send_count = send_count + 1,
                last_sent = CURRENT_TIMESTAMP
        """
        select_sql = "SELECT * FROM file_tracking WHERE file_hash = ?"

        try:
            async with self.database.transaction_write("increment_send_count") as conn:
                _ = await conn.execute(upsert_sql, (guild_id, file_hash))
                async with conn.execute(select_sql, (file_hash,)) as cursor:
                    updated = await cursor.fetchone()
                    if updated is None:
                        return None
                    return self._row_to_file_record(updated)
        except aiosqlite.Error:
            logger.exception("Error incrementing send count")
            raise

    async def update_converted_file(
        self,
        file_hash: str,
        converted_path: Path,
        converted_hash: str,
        converted_size: int,
    ) -> FileRecord | None:
        """Update the converted file path, hash, and size for a file record.

        :param file_hash: The file hash of the file record to update the conversion
        :type file_hash: str
        :param converted_path:
        :type converted_path: Path
        :param converted_hash: The converted file hash
        :type converted_hash: str
        :param converted_size: The converted file size
        :type converted_size: int
        :return: The updated file record if successful, otherwise None
        :rtype: FileRecord | None
        """
        sql = """
        UPDATE file_tracking SET
        converted_path = ?,
        converted_hash = ?,
        converted_size = ?
        WHERE file_hash = ?
        RETURNING *"""
        values = (
            self.paths.encode(converted_path),
            converted_hash,
            converted_size,
            file_hash,
        )
        async with (
            self.database.transaction_write(
                "update_converted_file",
            ) as conn,
            conn.execute(sql, values) as cursor,
        ):
            updated = await cursor.fetchone()
            if updated is None:
                return None
            return self._row_to_file_record(updated)

    async def clear_conversion(self, file_hash: str) -> FileRecord | None:
        """Clear the conversion details for a file record.

        :param file_hash: The file hash of the file record to clear the conversion
        :type file_hash: str
        :return: The updated file record if successful, otherwise None
        :rtype: FileRecord | None
        """
        sql = """
        UPDATE file_tracking SET
        converted_path = NULL,
        converted_hash = NULL,
        converted_size = NULL
        WHERE file_hash = ?
        RETURNING *"""
        async with (
            self.database.transaction_write(
                "clear_conversion",
            ) as conn,
            conn.execute(sql, (file_hash,)) as cursor,
        ):
            updated = await cursor.fetchone()
            if updated is None:
                return None
            return self._row_to_file_record(updated)

    async def replace_file_at_path(self, record: FileRecord) -> None:
        """Replace changed content atomically, retaining an existing duplicate.

        Deleting the old identity also deletes its usage counters. Conversion and
        usage never move to different bytes merely because a filename is reused.
        """
        values = self._serialize_insert_record(record)
        async with self.database.transaction_write("replace_file_at_path") as conn:
            _ = await conn.execute(
                self.paths.query(
                    "DELETE FROM file_tracking WHERE file_path = ? AND file_hash != ?"
                ),
                (self.paths.encode(record.file_path), record.file_hash),
            )
            _ = await conn.execute(
                """INSERT INTO file_tracking
                (file_hash, file_path, file_size, category, created_at)
                VALUES (:file_hash, :file_path, :file_size, :category, :created_at)
                ON CONFLICT(file_hash) DO NOTHING""",
                values,
            )

    async def is_path_referenced(self, path: Path) -> bool:
        """Check ownership before discarding a possibly committed output."""
        async with self.database.read_cursor() as cursor:
            _ = await cursor.execute(
                self.paths.query(
                    """SELECT 1 FROM file_tracking WHERE file_path = ?
                    OR converted_path = ?"""
                ),
                (self.paths.encode(path), self.paths.encode(path)),
            )
            return await cursor.fetchone() is not None

    async def delete_file_record_by_hash(self, file_hash: str) -> bool:
        """Delete a file record from the database.

        :param str file_hash: The file hash of the file record to delete.
        :return bool: True if deleted, False only if the record was already absent.
        :raises aiosqlite.Error: If the deletion transaction fails.
        """
        sql = "DELETE FROM file_tracking WHERE file_hash = ?"
        try:
            async with (
                self.database.transaction_write(
                    "delete_file_record_by_hash",
                ) as conn,
                conn.execute(sql, (file_hash,)) as cursor,
            ):
                return cursor.rowcount > 0
        except aiosqlite.Error:
            logger.exception("Failed to delete file record: %s", file_hash)
            raise

    async def get_file_record_by_path(self, file_path: Path) -> FileRecord | None:
        """Get a file record from the database based on its exact file path.

        :param Path file_path: The file path of the file record to retrieve.
        :return FileRecord | None: The file record if found, otherwise None.
        """
        sql = self.paths.query("SELECT * FROM file_tracking WHERE file_path = ?")
        async with self.database.read_cursor() as cursor:
            _ = await cursor.execute(sql, (self.paths.encode(file_path),))
            row = await cursor.fetchone()
            if row is None:
                return None
            return self._row_to_file_record(row)

    async def delete_file_record_by_path(self, file_path: Path) -> bool:
        """Delete a file record from the database based on its file path.

        :param Path file_path: The file path of the file record to delete.
        :return bool: True if deleted, False only if the record was already absent.
        :raises aiosqlite.Error: If the deletion transaction fails.
        """
        sql = self.paths.query("DELETE FROM file_tracking WHERE file_path = ?")
        try:
            async with (
                self.database.transaction_write(
                    "delete_file_record_by_path",
                ) as conn,
                conn.execute(sql, (self.paths.encode(file_path),)) as cursor,
            ):
                return cursor.rowcount > 0
        except aiosqlite.Error:
            logger.exception("Failed to delete by path: %s", file_path)
            raise

    async def get_count_of_type(
        self,
        category: str,
    ) -> int:
        """Get the count of file records for a specific category.

        :param str category: The category of the file records to count.
        :return int: The count of file records for the specified category.
        """
        sql = "SELECT COUNT(*) FROM file_tracking WHERE category = ?"
        async with self.database.read_cursor() as cursor:
            _ = await cursor.execute(sql, (category,))
            row = await cursor.fetchone()
            if row is None:
                return 0
            return _COUNT_ADAPTER.validate_python(row[0], strict=True)

    async def get_unsent_files(self, guild_id: str, category: str) -> list[FileRecord]:
        """Get all file records that have not been sent.

        :return list[FileRecord]: A list of file records that have not been sent.
        """
        sql = """
        SELECT ft.*
        FROM file_tracking AS ft
        LEFT JOIN guild_file_usage AS gfu
            ON gfu.file_hash = ft.file_hash
            AND gfu.guild_id = ?
        WHERE ft.category = ?
            AND COALESCE(gfu.send_count, 0) = 0
        """
        async with self.database.read_cursor() as cursor:
            _ = await cursor.execute(sql, (guild_id, category))
            rows = await cursor.fetchall()
        return _FILE_RECORDS_ADAPTER.validate_python(
            self._record_fields(row) for row in rows
        )

    async def get_files_larger_than(self, size: int) -> list[FileRecord]:
        """Get all file records that are larger than a specific size.

        :param int size: The size in bytes to compare against
        :return: A list of file records that are larger than the specified size.
        :rtype: list[FileRecord]
        """
        sql = "SELECT * FROM file_tracking WHERE file_size > ?"
        async with self.database.read_cursor() as cursor:
            _ = await cursor.execute(sql, (size,))
            rows = await cursor.fetchall()
            return [self._row_to_file_record(row) for row in rows]

    async def get_all_file_hashes(self) -> tuple[str, ...]:
        """Get all file hashes from the database.

        :return tuple[str, ...]: A tuple of file hashes.
        """
        sql = "SELECT file_hash FROM file_tracking"
        async with self.database.read_cursor() as cursor:
            _ = await cursor.execute(sql)
            rows = await cursor.fetchall()
            return tuple(
                _TEXT_ADAPTER.validate_python(row[0], strict=True) for row in rows
            )

    async def get_all_filepaths_of_category(self, category: str) -> tuple[Path, ...]:
        """Get all file paths of a specific category.

        :param str category: The category of the file records to retrieve.
        :return tuple[Path, ...]: A tuple of file paths.
        """
        sql = "SELECT file_path FROM file_tracking WHERE category = ?"
        async with self.database.read_cursor() as cursor:
            _ = await cursor.execute(sql, (category,))
            rows = await cursor.fetchall()
            return tuple(
                self.paths.decode(_TEXT_ADAPTER.validate_python(row[0], strict=True))
                for row in rows
            )

    async def get_file_records_by_filename(self, filename: str) -> list[FileRecord]:
        """Get all file records by filename using a LIKE query.

        :param str filename: Partial filename or path to search for
        :return list[FileRecord]: Matching file records
        """
        sql = "SELECT * FROM file_tracking WHERE file_path LIKE ?"
        async with self.database.read_cursor() as cursor:
            _ = await cursor.execute(sql, (f"%{filename}%",))
            rows = await cursor.fetchall()
            return [self._row_to_file_record(row) for row in rows]
