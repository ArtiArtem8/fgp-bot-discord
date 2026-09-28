"""File management system for synchronizing directory contents with a database.

This module provides functionality to track files in specified directories,
record their metadata in a database, and detect new or duplicate files using
hash-based comparisons. It's designed to handle asynchronous file operations
and maintain consistency between disk contents and database records.
"""

import asyncio
import contextlib
import logging
import random
import secrets
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from weakref import WeakValueDictionary

import discord

from config import CATEGORY_MAP, CONVERTED_DIR, MAX_FILE_SIZE, MAX_UPLOAD_SIZE
from core.exceptions import FileTooLargeError, NoReadyFileError
from core.models import FileRecord
from core.repositories import FileRepository
from core.services.file_variants import available_file_path
from utils import (
    file_exists,
    get_count_of_files,
    get_file_size,
    get_files,
    hash_file,
    remove_file,
    touch_file_exclusive,
    write_to_file_exclusive,
)
from utils.compress_utils import compress_image, compress_video
from utils.task_utils import finish_owned_task

logger = logging.getLogger("FileManager")


class FileManager:
    """Manages synchronization between file directories and a database.

    This class handles the detection of new files, hash-based duplicate checking,
    and maintaining consistent records in the associated database. It operates
    on predefined directory categories specified in CATEGORY_MAP.

    Attributes:
        db: Database interface for storing and querying file records

    """

    def __init__(self, db: FileRepository) -> None:
        """Initialize the FileManager with a database connection.

        :param FileRepository db: Configured repository instance.
                  The manager will use this connection for all database operations.

        .. note::
            The FileManager does not manage the database connection lifecycle -
            the provided database should already be properly initialized.

        """
        self.db: FileRepository = db
        self._mutation_lock: asyncio.Lock = asyncio.Lock()
        self._file_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._pending_uploads: set[Path] = set()

    def _file_lock(self, file_hash: str) -> asyncio.Lock:
        """Share coordination for conversion, replacement and deletion of one file."""
        return self._file_locks.setdefault(file_hash, asyncio.Lock())

    @staticmethod
    def _build_candidate_path(
        directory: Path,
        stem: str,
        suffix: str,
        counter: int,
    ) -> Path:
        """Build a unique candidate path with optional numeric suffix.

        Counter 1 uses the plain stem, subsequent counters append `_N`.
        """
        filename_stem = stem if counter == 1 else f"{stem}_{counter}"
        return directory / f"{filename_stem}{suffix}"

    @staticmethod
    def _is_compressed_stem(stem: str) -> bool:
        """Return True for canonical compressed names.

        Accepts `<stem>_compressed` and `<stem>_compressed_<number>`.
        """
        if stem.endswith("_compressed"):
            return True
        prefix, marker, tail = stem.rpartition("_compressed_")
        return bool(prefix and marker and tail.isdigit())

    async def load_all_files(self) -> None:
        """Load new unique files from all configured directories into the database.

        Also removes files from the database that are no longer present on disk.

        Remain files if a converted version exists but the original is lost.
        """
        logger.info("Initiating file database synchronization")

        async with self._mutation_lock:
            potential_records = await self._collect_potential_records()
            if not potential_records:
                logger.info("No new files found for processing")
                return

            unique_records = self._deduplicate_records(potential_records)
            existing_hashes = set(await self.db.get_all_file_hashes())
            final_records = [
                r for r in unique_records if r.file_hash not in existing_hashes
            ]

            await self._process_final_records(final_records)

    async def _collect_potential_records(self) -> list[FileRecord]:
        """Gather potential new file records from all configured directories.

        :return list[FileRecord]: List of potential new file records
        """
        records: list[FileRecord] = []
        for directory, category in CATEGORY_MAP.items():
            records.extend(await self._process_directory(directory, category))
        return records

    async def _process_directory(
        self,
        directory: Path,
        category: str,
    ) -> list[FileRecord]:
        """Process a directory recursively and return new file records.

        if a file exists in the database but not on disk, it will be deleted from the db

        :param Path directory: Directory path to process
        :param str category: Category of the directory
        :return: New file records for files not in the database
        :rtype: list[FileRecord]
        """
        logger.debug("Processing directory: %s (%s)", directory, category)
        if not await asyncio.to_thread(directory.is_dir):
            logger.warning(
                "Media directory unavailable; retaining its records: %s", directory
            )
            return []

        existing_db_paths = set(await self.db.get_all_filepaths_of_category(category))
        disk_count = await get_count_of_files(directory)
        db_count = await self.db.get_count_of_type(category)
        new_records: list[FileRecord] = []

        if disk_count == db_count:
            logger.warning("Directory %s - file counts match", category)
        else:
            logger.debug("Mismatch detected: DB=%d, Disk=%d", db_count, disk_count)

        disk_paths: set[Path] = set()
        async for file_path in get_files(directory):
            disk_paths.add(file_path)
            if self._is_compressed_stem(file_path.stem):
                logger.debug("Skipping compressed file: %s", file_path)
                continue

            candidate = await self._build_file_record(file_path, category)
            if file_path in existing_db_paths:
                await self._refresh_existing(candidate)
            else:
                new_records.append(candidate)

        for path in existing_db_paths - disk_paths:
            await self._reconcile_missing(path, category)
        return new_records

    async def _reconcile_missing(self, path: Path, category: str) -> None:
        """Remove missing entries only after checking the latest owned conversion."""
        record = await self.db.get_file_record_by_path(path)
        if record is None:
            return
        async with self._file_lock(record.file_hash):
            record = await self.db.get_file_record_by_path(path)
            if record is None or await file_exists(path):
                return
            converted = record.converted_path
            if converted is not None and (
                await file_exists(converted)
                or not await asyncio.to_thread(converted.parent.is_dir)
            ):
                return
            logger.warning("Missing media: %s (Category: %s)", path, category)
            _ = await self.db.delete_file_record_by_path(path)

    async def _refresh_existing(self, candidate: FileRecord) -> None:
        """Replace changed content with a fresh identity, including same-size edits."""
        old = await self.db.get_file_record_by_path(candidate.file_path)
        if old is None or old.file_hash == candidate.file_hash:
            return
        async with self._file_lock(old.file_hash):
            # Conversion may have finished while this scan waited for the file.
            old = await self.db.get_file_record_by_path(candidate.file_path)
            await self.db.replace_file_at_path(candidate)
            if old and old.converted_path is not None:
                await self._discard_unreferenced(old.converted_path)

    def _deduplicate_records(self, records: list[FileRecord]) -> list[FileRecord]:
        """Remove duplicate records based on file hash.

        :param list[FileRecord] records: List of file records to deduplicate
        :return list[FileRecord]: List of unique file records
        """
        hash_groups: dict[str, list[FileRecord]] = defaultdict(list)
        for record in records:
            hash_groups[record.file_hash].append(record)

        unique_records: list[FileRecord] = []
        for file_hash, group in hash_groups.items():
            if len(group) > 1:
                self._log_duplicates(file_hash, group)
            unique_records.append(group[0])

        return unique_records

    def _log_duplicates(self, file_hash: str, group: list[FileRecord]) -> None:
        """Log detailed information about duplicate files.

        :param str file_hash: Hash of the duplicate files
        :param list[FileRecord] group: List of duplicate file records
        """
        logger.warning("Duplicate files found with hash %s:", file_hash)
        for record in group:
            logger.warning("  - %s (Category: %s)", record.file_path, record.category)
        logger.info("Keeping first occurrence: %s", group[0].file_path)

    async def _process_final_records(self, records: list[FileRecord]) -> None:
        """Insert the final list of new unique file records into the database.

        :param list[FileRecord] records: List of file records to insert
        """
        if not records:
            logger.info("All potential files already exist in database")
            return

        logger.info("Inserting %d new unique file records", len(records))
        await self.db.insert_file_records(records)
        logger.debug("Successfully completed database update")

    async def _build_file_record(self, file_path: Path, category: str) -> FileRecord:
        """Create a FileRecord for the specified file path and category.

        :param Path file_path: Path to the file
        :param str category: Category of the file
        :return FileRecord: The created file record
        :raises Exception: If file processing fails
        """
        try:
            return FileRecord(
                file_path=file_path,
                file_hash=await hash_file(file_path),
                file_size=await get_file_size(file_path),
                category=category,
                created_at=datetime.now(UTC),
            )
        except Exception:
            logger.exception("Failed to process file %s.", file_path)
            raise

    async def compress_all_large_files(self) -> None:
        """Compress all media files larger than MAX_FILE_SIZE and update database."""
        max_size_bytes = MAX_FILE_SIZE

        large_files = await self.db.get_files_larger_than(max_size_bytes)
        logger.debug("Found %d large files to compress", len(large_files))
        logger.debug(
            "Target size: %d bytes (%.2f MB)",
            max_size_bytes,
            max_size_bytes / 1024 / 1024,
        )
        for file_record in large_files:
            _ = await self.compress_file_into_db(file_record)

    async def delete_original_file(self, file_record: FileRecord) -> None:
        """Delete the original file if a converted version exists.

        :param FileRecord file_record: The file record to process
        """
        if file_record.converted_path is None or not await file_exists(
            file_record.converted_path
        ):
            logger.warning(
                "File %s does not have a converted file, skipping deletion.",
                file_record.file_path,
            )
            return
        await self.try_unlink(file_record.file_path)

    async def download_file(
        self,
        attachment: discord.Attachment,
        category: str,
    ) -> FileRecord:
        """Download a Discord attachment and create a file record.

        :param discord.Attachment attachment: The attachment to download
        :param str category: The category for the file
        :return FileRecord: The file record for the downloaded file
        :raises ValueError: If the category is invalid
        """
        target_dir = None
        for dir_path, cat in CATEGORY_MAP.items():
            if cat == category:
                target_dir = dir_path
                break

        if target_dir is None:
            msg = f"Invalid category: {category}"
            raise ValueError(msg)

        if attachment.size > MAX_UPLOAD_SIZE:
            raise FileTooLargeError(attachment.size, MAX_UPLOAD_SIZE)

        filename = Path(attachment.filename or secrets.token_urlsafe(16)).name
        if not filename:
            filename = secrets.token_urlsafe(16)

        async with asyncio.timeout(30):
            data = await attachment.read()
        if len(data) > MAX_UPLOAD_SIZE:
            raise FileTooLargeError(len(data), MAX_UPLOAD_SIZE)
        task = asyncio.create_task(
            self._stage_upload(data, filename, category, target_dir)
        )
        try:
            return await finish_owned_task(task)
        except asyncio.CancelledError:
            if not task.cancelled() and task.exception() is None:
                await self.discard_pending_file(task.result())
            raise

    async def _stage_upload(
        self, data: bytes, filename: str, category: str, target_dir: Path
    ) -> FileRecord:
        """Keep unconfirmed files outside discovery until their publication commits."""
        directory = target_dir.parent / ".fgp-staging" / secrets.token_hex(16)
        await asyncio.to_thread(directory.mkdir, parents=True)
        dest = directory / filename
        self._pending_uploads.add(dest)
        try:
            await write_to_file_exclusive(dest, data)
            return await self._build_file_record(dest, category)
        except BaseException:
            await self.try_unlink(dest)
            self._pending_uploads.discard(dest)
            await asyncio.to_thread(directory.rmdir)
            raise

    async def compress_file(
        self,
        record: FileRecord,
        target_size: int = MAX_FILE_SIZE,
    ) -> FileRecord | None:
        """Compress the file and return a new record for the compressed version.

        :param FileRecord record: The file record to compress
        :return: New record for the compressed file, or None if compression fails
        :rtype: FileRecord | None
        """
        try:
            suffix = record.file_path.suffix.lower()
            logger.debug("Compressing file: %s", record.file_path)
            if suffix in [".jpg", ".jpeg", ".png", ".gif"]:
                compressed_path = await compress_image(record.file_path, target_size)
            elif suffix in [".mp4", ".avi", ".mov", ".mkv", ".webm"]:
                container = record.file_path.suffix[1:]
                compressed_path = await compress_video(
                    record.file_path,
                    target_size,
                    container,
                )
            else:
                logger.warning("Unsupported file type: %s", record.file_path)
                return None

            # Finishing owns a filesystem worker. Cancellation must wait for it
            # before removing paths that the worker may still write or open.
            task = asyncio.create_task(
                self._finish_compression(record, compressed_path)
            )
            try:
                return await asyncio.shield(task)
            except asyncio.CancelledError:
                try:
                    completed = await task
                # This task belongs to the cancelled operation; report its failure
                # without replacing the caller's cancellation with a cleanup error.
                # pylint: disable-next=broad-exception-caught
                except Exception:
                    logger.exception(
                        "Compression finalization failed during cancellation"
                    )
                else:
                    await self.try_unlink(completed.file_path)
                raise

        except (OSError, ValueError, RuntimeError):
            logger.exception("Compression failed.")
            return None

    async def _finish_compression(
        self, record: FileRecord, compressed_path: Path
    ) -> FileRecord:
        """Own intermediate paths until complete metadata is ready for the caller."""
        async with contextlib.AsyncExitStack() as cleanup:
            _ = cleanup.push_async_callback(self.try_unlink, compressed_path)
            converted_dir = CONVERTED_DIR / record.category
            await asyncio.to_thread(converted_dir.mkdir, parents=True, exist_ok=True)
            compressed_stem = f"{record.file_path.stem}_compressed"
            suffix = compressed_path.suffix
            counter = 1

            while True:
                final_path = self._build_candidate_path(
                    converted_dir,
                    compressed_stem,
                    suffix,
                    counter,
                )
                try:
                    await touch_file_exclusive(final_path)
                except FileExistsError:
                    counter += 1
                    continue

                _ = cleanup.push_async_callback(self.try_unlink, final_path)
                _ = await asyncio.to_thread(compressed_path.replace, final_path)
                break

            completed = FileRecord(
                file_path=final_path,
                file_hash=await hash_file(final_path),
                file_size=await get_file_size(final_path),
                category=record.category,
                created_at=datetime.now(UTC),
            )
            _ = cleanup.pop_all()
            return completed

    async def fetch_unsent_file(
        self,
        guild_id: str,
        category: str,
    ) -> FileRecord | None:
        """Retrieve an unsent file for the guild and category under the size limit.

        :param str guild_id: The guild ID
        :param str category: The category of the file
        :return: A ready record, or None only when there are no unsent records.
        :raises NoReadyFileError: Unsent records exist but could not be prepared.
        :rtype: FileRecord | None
        """
        max_attempts = 4

        records = await self.db.get_unsent_files(guild_id, category)
        if not records:
            return None
        random.shuffle(records)
        for record in records:
            if await available_file_path(record, MAX_FILE_SIZE) is not None:
                return record
        for record in records[:max_attempts]:
            converted = await self.compress_file_into_db(record)
            if (
                converted
                and await available_file_path(converted, MAX_FILE_SIZE) is not None
            ):
                return converted
        raise NoReadyFileError(
            min(len(records), max_attempts),
            budget_exhausted=len(records) > max_attempts,
        )

    async def try_unlink(self, path: Path) -> None:
        """Attempt to delete the specified file path, logging any errors.

        :param Path path: The file path to delete
        """
        try:
            await remove_file(path)
            logger.debug("Unlinked %s.", path)
        except FileNotFoundError:
            logger.debug("File not found: %s", path)
        except OSError:
            logger.exception("Failed to unlink %s.", path)

    async def delete_file_record(self, file_record: FileRecord) -> None:
        """Remove the file record from the database and delete associated files.

        Retain metadata until every unlink succeeds. A failed operation can be
        retried: missing copies are accepted, filesystem and database errors propagate.
        Filesystem removal and the database transaction are not atomic together.

        :param FileRecord file_record: The file record to delete
        """
        async with self._mutation_lock, self._file_lock(file_record.file_hash):
            current = await self.db.get_file_record_by_hash(file_record.file_hash)
            if current is None:
                return
            for path in (current.file_path, current.converted_path):
                if path is not None:
                    with contextlib.suppress(FileNotFoundError):
                        await remove_file(path)
            _ = await self.db.delete_file_record_by_hash(file_record.file_hash)

    async def discard_pending_file(self, file_record: FileRecord) -> None:
        """Remove unpersisted upload files without deleting an existing duplicate."""
        async with self._mutation_lock:
            for path in (file_record.file_path, file_record.converted_path):
                if path is not None:
                    await self._discard_unreferenced(path)
            if file_record.file_path in self._pending_uploads:
                self._pending_uploads.discard(file_record.file_path)
                await asyncio.to_thread(file_record.file_path.parent.rmdir)

    async def delete_file_metadata(self, file_record: FileRecord) -> bool:
        """Remove metadata after any pending conversion publication has settled."""
        async with self._mutation_lock, self._file_lock(file_record.file_hash):
            return await self.db.delete_file_record_by_hash(file_record.file_hash)

    async def _discard_unreferenced(self, path: Path) -> None:
        """Reconcile ambiguous commits before deleting an owned output.

        If the database cannot be read, retain the file for recovery rather than
        risking deletion of a published copy.
        """
        if not await self.db.is_path_referenced(path):
            await self.try_unlink(path)

    async def increment_send_count(self, file_hash: str, guild_id: str) -> None:
        """Increase the send count for the file and guild, updating the last sent time.

        :param str file_hash: The file hash of the file record to update.
        :param str guild_id: The guild ID associated with the file record.
        """
        _ = await self.db.increment_send_count(file_hash, guild_id)

    async def check_file_size(self, file_path: Path) -> tuple[int, bool]:
        """Determine the file size and if it is within the allowed size limit.

        :param Path file_path: The path to the file.
        :return: File size and if it's under the limit
        :rtype: tuple[int, bool]
        """
        file_size = await get_file_size(file_path)
        return (file_size, file_size <= MAX_FILE_SIZE)

    async def add_file_to_db(self, file_record: FileRecord) -> FileRecord | None:
        """Insert a new file record into the database after validation.

        :param FileRecord file_record: The file record to add
        :return: The added file record, or None if addition fails
        :rtype: FileRecord | None
        """
        # Validate category
        category = file_record.category
        if category not in CATEGORY_MAP.values():
            logger.error("Invalid category: %s", category)
            return None

        file_path = file_record.file_path
        if not await file_exists(file_path):
            logger.error("File does not exist: %s", file_path)
            return None

        converted_path = file_record.converted_path
        if converted_path and not await file_exists(converted_path):
            logger.error("Converted file does not exist: %s", converted_path)
            return None

        async with self._mutation_lock:
            existing_record = await self.db.get_file_record_by_hash(
                file_record.file_hash
            )
            if existing_record:
                logger.info("File already exists in database: %s", file_path)
                if existing_record.file_path != file_path:
                    await self.try_unlink(file_path)
                return existing_record

            task = asyncio.create_task(self._publish_upload(file_record))
            return await finish_owned_task(task)

    async def _publish_upload(self, record: FileRecord) -> FileRecord:
        """Publish a staged upload; restore staging after a rejected database insert."""
        staged = record.file_path
        if staged not in self._pending_uploads:
            await self.db.insert_file_record(record)
            return record
        directory = next(
            path
            for path, category in CATEGORY_MAP.items()
            if category == record.category
        )
        counter = 1
        while True:
            destination = self._build_candidate_path(
                directory, staged.stem, staged.suffix, counter
            )
            try:
                await touch_file_exclusive(destination)
                break
            except FileExistsError:
                counter += 1
        try:
            _ = await asyncio.to_thread(staged.replace, destination)
            record.file_path = destination
            await self.db.insert_file_record(record)
        except BaseException:
            if not await self.db.is_path_referenced(destination):
                if await file_exists(destination) and not await file_exists(staged):
                    _ = await asyncio.to_thread(destination.replace, staged)
                else:
                    await self.try_unlink(destination)
                record.file_path = staged
            raise
        finally:
            if record.file_path != staged:
                self._pending_uploads.discard(staged)
                await asyncio.to_thread(staged.parent.rmdir)
        return record

    async def compress_file_into_db(self, file_record: FileRecord) -> FileRecord | None:
        """Repair/publish one conversion, coordinating all callers and deletion."""
        async with self._file_lock(file_record.file_hash):
            current = await self.db.get_file_record_by_hash(file_record.file_hash)
            if current is None:
                return None
            if await available_file_path(current, MAX_FILE_SIZE) is not None:
                return current
            compressed = await self.compress_file(current)
            if compressed is None:
                return None
            task = asyncio.create_task(self._publish_conversion(current, compressed))
            return await finish_owned_task(task)

    async def _publish_conversion(
        self, source: FileRecord, converted: FileRecord
    ) -> FileRecord | None:
        """Retain ownership until the database confirms or rejects the new path."""
        try:
            result = await self.db.update_converted_file(
                source.file_hash,
                converted.file_path,
                converted.file_hash,
                converted.file_size,
            )
        finally:
            await self._discard_unreferenced(converted.file_path)
        if (
            result
            and source.converted_path
            and source.converted_path != converted.file_path
        ):
            await self._discard_unreferenced(source.converted_path)
        return result

    async def find_file(self, file_id: str, category: str) -> FileRecord | None:
        """Find a file by its identifier and category.

        Returns if exactly one match is found else None.

        :param str file_id: The file identifier (hash or filename)
        :param str category: The category of the file
        :return FileRecord | None: The file record if found, otherwise None
        """
        records = await self.find_files(file_id, category)

        # prioritize exact hash match
        if any((record := r).file_hash == file_id for r in records):
            return record
        if len(records) > 1:
            logger.warning(
                "Found multiple files with the same filename: %s",
                file_id,
            )
            return None
        if records:
            return records[0]
        return None

    async def find_files(
        self,
        file_id: str,
        category: str | None = None,
    ) -> list[FileRecord]:
        """Find files by identifier and optionally filter by category.

        Returns multiple files when searching by filename, as multiple
        files can have the same name but different hashes.

        :param str file_id: The file identifier (hash or filename)
        :param str | None category: Optional category to filter results
        :return list[FileRecord]: List of matching file records
        """
        results: dict[str, FileRecord] = {}

        record_by_hash = await self.db.get_file_record_by_hash(file_id)
        if record_by_hash:
            if category is None or record_by_hash.category == category:
                results[record_by_hash.file_hash] = record_by_hash
            if category and record_by_hash.category != category:
                logger.warning(
                    "File with hash %s is in category %s, not %s",
                    file_id,
                    record_by_hash.category,
                    category,
                )

        records_by_name = {
            r.file_hash: r
            for r in await self.db.get_file_records_by_filename(file_id)
            if r.category == category or category is None
        }

        results.update(records_by_name)
        logger.debug("Found %d file records for %s", len(results), file_id)
        return list(results.values())

    async def get_file_record_by_hash(self, file_hash: str) -> FileRecord | None:
        """Retrieve a file record by its hash.

        :param str file_hash: The hash of the file
        :return: The file record if found, otherwise None
        :rtype: FileRecord | None
        """
        return await self.db.get_file_record_by_hash(file_hash)
