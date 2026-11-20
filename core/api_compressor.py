"""Compression service for API-downloaded files."""

import asyncio
import logging
import uuid
from contextlib import AsyncExitStack
from dataclasses import dataclass
from pathlib import Path

import aiofiles

from config import MAX_FILE_SIZE, TEMP_DIR
from core.exceptions import FileTooLargeError
from utils.async_file_utils import write_to_file_exclusive
from utils.compress_utils import VideoEncoding, compress_image, compress_video

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class CompressorConfig:
    """Configuration for ApiCompressor."""

    temp_dir: Path = TEMP_DIR
    max_file_size: int = MAX_FILE_SIZE


@dataclass(frozen=True, slots=True)
class CompressionResult:
    """Result of compression operation."""

    data: bytes
    filename: str
    was_compressed: bool
    original_size: int
    final_size: int


# File extension mappings
_IMAGE_EXTENSIONS = frozenset({".jpg", ".jpeg", ".png", ".gif"})
_VIDEO_EXTENSIONS = frozenset({".mp4", ".avi", ".mov", ".mkv", ".webm"})


# This resource owner exposes one complete compression operation.
# pylint: disable-next=too-few-public-methods
class ApiCompressor:
    """Handles temporary file storage and compression for API downloads."""

    def __init__(self, config: CompressorConfig | None = None) -> None:
        """Initialize with config (defaults from config.py if None).

        :param config: Temporary directory and delivery size limit.
        """
        self._config: CompressorConfig = config or CompressorConfig()

    async def compress_if_needed(
        self,
        data: bytes,
        filename: str,
    ) -> CompressionResult:
        """Compress file if >MAX_FILE_SIZE, raises FileTooLargeError if still too big.

        :param bytes data: Raw file bytes
        :param str filename: Original filename with extension
        :return CompressionResult: Compression result with data and metadata
        :raises FileTooLargeError: If compressed file still exceeds max_file_size
        """
        original_size = len(data)

        if original_size <= self._config.max_file_size:
            return CompressionResult(
                data=data,
                filename=filename,
                was_compressed=False,
                original_size=original_size,
                final_size=original_size,
            )

        logger.info(
            "File %s (%d bytes) exceeds limit, compressing...",
            filename,
            original_size,
        )

        temp_path = await self._write_temp_file(data, filename)
        async with AsyncExitStack() as cleanup:
            _ = cleanup.push_async_callback(self._cleanup_file, temp_path)
            compressed_path = await self._compress_file(temp_path)
            if compressed_path != temp_path:
                _ = cleanup.push_async_callback(self._cleanup_file, compressed_path)
            result_data = await self._read_file(compressed_path)
            final_size = len(result_data)

            if final_size > self._config.max_file_size:
                raise FileTooLargeError(final_size, self._config.max_file_size)

            logger.info(
                "Compressed %s: %d -> %d bytes (%.1f%% reduction)",
                filename,
                original_size,
                final_size,
                (1 - final_size / original_size) * 100,
            )

            return CompressionResult(
                data=result_data,
                filename=compressed_path.name,
                was_compressed=True,
                original_size=original_size,
                final_size=final_size,
            )

    async def _write_temp_file(self, data: bytes, filename: str) -> Path:
        """Write data to temporary file for compression processing.

        :param bytes data: File data to write
        :param str filename: Original filename for extension
        :return Path: Path to written temp file
        """
        await asyncio.to_thread(
            self._config.temp_dir.mkdir, parents=True, exist_ok=True
        )
        suffix = Path(filename).suffix
        temp_name = f"{uuid.uuid4()}{suffix}"
        temp_path = self._config.temp_dir / temp_name

        await write_to_file_exclusive(temp_path, data)
        return temp_path

    async def _compress_file(self, path: Path) -> Path:
        """Compress file based on type.

        :param Path path: Path to file to compress
        :return Path: Path to compressed file
        :raises ValueError: If unsupported file type
        """
        suffix = path.suffix.lower()

        if suffix in _IMAGE_EXTENSIONS:
            return await compress_image(path, self._config.max_file_size)
        if suffix in _VIDEO_EXTENSIONS:
            return await compress_video(
                path,
                self._config.max_file_size,
                encoding=VideoEncoding(container=suffix[1:]),
            )

        msg = f"Unsupported file type: {suffix}"
        raise ValueError(msg)

    async def _read_file(self, path: Path) -> bytes:
        """Read file contents.

        :param Path path: Path to file
        :return bytes: File contents
        """
        async with aiofiles.open(path, "rb") as f:
            return await f.read()

    async def _cleanup_file(self, path: Path) -> None:
        """Remove temp file if it exists.

        :param Path path: Path to cleanup
        """
        await asyncio.to_thread(path.unlink, missing_ok=True)
        logger.debug("Removed temp file: %s", path)
