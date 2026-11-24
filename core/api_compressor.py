"""Prepare API downloads with a consistent upload limit and owned temporary files."""

import asyncio
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

from config import MAX_FILE_SIZE, TEMP_DIR
from utils import get_file_size
from utils.async_file_utils import write_to_file_exclusive
from utils.compress_utils import encode_delivery_candidate
from utils.media.errors import PreparationError, PreparationFailure
from utils.media.formats import attachment_name
from utils.task_utils import finish_owned_task


@dataclass(frozen=True, slots=True)
class CompressorConfig:
    """Temporary directory and configured delivery limit."""

    temp_dir: Path = TEMP_DIR
    max_file_size: int = MAX_FILE_SIZE


@dataclass(frozen=True, slots=True)
class CompressionResult:
    """Own upload-ready bytes or describe an oversized candidate with no payload."""

    data: bytes | None
    filename: str
    was_compressed: bool
    original_size: int
    final_size: int
    target_size: int


class ApiCompressor:
    """Own temporary source and candidate files until preparation returns."""

    def __init__(self, config: CompressorConfig | None = None) -> None:
        """Select the temporary directory and maximum candidate size."""
        self._config: CompressorConfig = config or CompressorConfig()

    async def compress_if_needed(
        self, data: bytes, filename: str, *, target_size: int | None = None
    ) -> CompressionResult:
        """Pass through a fitting original or return the measured encode outcome."""
        limit = self._target_size(target_size)
        suffix = Path(filename).suffix.lower()
        if not data:
            raise PreparationError(PreparationFailure.INVALID_MEDIA)
        if len(data) <= limit:
            return CompressionResult(
                data=data,
                filename=attachment_name(suffix),
                was_compressed=False,
                original_size=len(data),
                final_size=len(data),
                target_size=limit,
            )
        async with self.staged_source(data, suffix) as source:
            return await self.prepare_file(source, target_size=limit)

    def _target_size(self, target_size: int | None) -> int:
        """Restrict the requested limit to the compressor's configured maximum."""
        maximum = self._config.max_file_size
        return maximum if target_size is None else min(maximum, target_size)

    @asynccontextmanager
    async def staged_source(self, data: bytes, suffix: str) -> AsyncGenerator[Path]:
        """Own a unique source path for the duration of preparation and decisions."""
        directory = self._config.temp_dir
        await asyncio.to_thread(directory.mkdir, parents=True, exist_ok=True)
        source = directory / (uuid.uuid4().hex + suffix)
        await write_to_file_exclusive(source, data)
        del data
        try:
            yield source
        finally:
            await self._discard(source)

    async def prepare_file(
        self, source: Path, *, target_size: int, gif_to_mp4: bool = False
    ) -> CompressionResult:
        """Read only a bounded, fitting result and always discard the owned encode."""
        limit = self._target_size(target_size)
        original_size = await get_file_size(source)
        candidate = await encode_delivery_candidate(
            source, limit, gif_to_mp4=gif_to_mp4
        )
        try:
            final_size = await get_file_size(candidate)
            payload = None
            if final_size <= limit:
                payload = await finish_owned_task(
                    asyncio.create_task(asyncio.to_thread(self._read, candidate, limit))
                )
                final_size = len(payload)
            if final_size == 0:
                raise PreparationError(PreparationFailure.ENCODING_FAILED)
            return CompressionResult(
                data=payload if final_size <= limit else None,
                filename=attachment_name(candidate.suffix.lower()),
                was_compressed=True,
                original_size=original_size,
                final_size=final_size,
                target_size=limit,
            )
        finally:
            if candidate != source:
                await self._discard(candidate)

    @staticmethod
    def _read(path: Path, limit: int) -> bytes:
        """Read at most one byte beyond the delivery limit."""
        with path.open("rb") as stream:
            return stream.read(limit + 1)

    @staticmethod
    async def _discard(path: Path) -> None:
        """Finish removing owned paths even after repeated cancellation."""
        await finish_owned_task(
            asyncio.create_task(asyncio.to_thread(path.unlink, missing_ok=True))
        )
