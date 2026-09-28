"""Utilities for working with files asynchronously."""

import asyncio
import contextlib
import hashlib
import logging
import os
from collections.abc import AsyncGenerator
from pathlib import Path

import aiofiles
import aiofiles.os as aios

from utils.task_utils import finish_owned_task

DEFAULT_CHUNK_SIZE = 65536

logger = logging.getLogger(__name__)


async def hash_file(file_path: Path, chunk_size: int = DEFAULT_CHUNK_SIZE) -> str:
    """Calculate the hash of the file asynchronously.

    Do not use this function too often, as it can be slow.
    Your disk/OS is your bottleneck.
    The difference in speed of different hashing algorithms is negligible.

    :param Path file_path: The path to the file to hash.
    :param int chunk_size: Size of chunks to read into memory (default: 64KB).
    :return str: Hexadecimal digest of the file's hash.
    """
    if chunk_size <= 0:
        msg = "chunk_size must be positive"
        raise ValueError(msg)
    async with aiofiles.open(file_path, "rb") as f:
        file_hash = hashlib.sha256()
        while chunk := await f.read(chunk_size):
            file_hash.update(chunk)
    return file_hash.hexdigest()


async def write_to_file(file_path: Path, data: bytes) -> None:
    """Write data to a file asynchronously.

    :param Path file_path: The path to the file to write to.
    :param bytes data: The data to write to the file.
    """
    async with aiofiles.open(file_path, "wb") as f:
        _ = await f.write(data)


async def write_to_file_exclusive(file_path: Path, data: bytes) -> None:
    """Write data to a new file asynchronously, failing if it already exists.

    :param Path file_path: The path to the file to write to.
    :param bytes data: The data to write.
    :raises FileExistsError: If the file already exists.
    """
    worker = asyncio.create_task(asyncio.to_thread(_write_exclusive, file_path, data))
    try:
        await finish_owned_task(worker)
    except asyncio.CancelledError:
        if not worker.cancelled() and worker.exception() is None:
            await asyncio.to_thread(file_path.unlink, missing_ok=True)
        raise


def _write_exclusive(file_path: Path, data: bytes) -> None:
    """Own open, write and close in one worker; never unlink a failed reservation."""
    stream = file_path.open("xb")
    try:
        with stream:
            _ = stream.write(data)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            file_path.unlink()
        raise


async def touch_file_exclusive(file_path: Path) -> None:
    """Create an empty file asynchronously, failing if it already exists.

    :param Path file_path: The path to create.
    :raises FileExistsError: If the file already exists.
    """
    await write_to_file_exclusive(file_path, b"")


async def get_file_size(file_path: Path) -> int:
    """Get the size of the file asynchronously.

    :param file_path: The path to the file whose size is to be determined.
    :type file_path: Path
    :return: The size of the file in bytes.
    :rtype: int
    """
    return (await aios.stat(file_path)).st_size


async def file_exists(file_path: Path) -> bool:
    """Check if the file exists asynchronously.

    :param file_path: The path to the file to check.
    :type file_path: Path
    :return: True if the file exists, False otherwise.
    :rtype: bool
    """
    return await aios.path.exists(file_path)


async def remove_file(file_path: Path) -> None:
    """Remove a file asynchronously.

    :param file_path: The path to the file to remove.
    :type file_path: Path
    """
    await aios.remove(file_path)


async def get_files(directory_path: Path) -> AsyncGenerator[Path, None]:
    """Get a list of files in a directory async, including files in subdirectories.

    :param directory_path: The path to the directory whose files are to be listed.
    :type directory_path: Path
    :yield: A generator of file paths in the directory and its subdirectories.
    :rtype: AsyncGenerator[Path, None]
    """
    try:
        entries = await asyncio.to_thread(_scan_directory, directory_path)
    except (FileNotFoundError, NotADirectoryError):
        logger.warning("Directory does not exist: %s", directory_path)
        return
    for entry_path, is_file, is_directory in entries:
        if is_file:
            yield entry_path
        elif is_directory:
            async for sub_entry in get_files(entry_path):
                yield sub_entry


def _scan_directory(directory: Path) -> list[tuple[Path, bool, bool]]:
    """Close directory handles in the worker and avoid following symlink cycles."""
    with os.scandir(directory) as entries:
        return [
            (
                Path(entry.path),
                entry.is_file(follow_symlinks=False),
                entry.is_dir(follow_symlinks=False),
            )
            for entry in entries
        ]


async def get_count_of_files(directory_path: Path) -> int:
    """Get the count of files in a directory async, including files in subdirectories.

    :param directory_path: The path to the directory whose files are to be counted.
    :type directory_path: Path
    :return: The count of files in the directory and its subdirectories.
    :rtype: int
    """
    count = 0
    async for _ in get_files(directory_path):
        count += 1
    return count
