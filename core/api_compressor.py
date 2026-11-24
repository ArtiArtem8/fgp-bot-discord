"""Prepare API downloads with a consistent upload limit and owned temporary files."""

import asyncio
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

from config import TEMP_DIR
from core.exceptions import FileTooLargeError
from utils import get_file_size
from utils.async_file_utils import write_to_file_exclusive
from utils.media import encode_delivery_candidate
from utils.media.errors import PreparationError, PreparationFailure
from utils.media.files import discard_output
from utils.task_utils import finish_owned_task


@dataclass(frozen=True, slots=True)
class PreparedAttachment:
    """Upload-ready bytes and the source size for an encoded variant."""

    data: bytes
    suffix: str
    original_size: int | None = None


class ApiCompressor:
    """Own temporary source and candidate files until preparation returns."""

    def __init__(self, temp_dir: Path = TEMP_DIR) -> None:
        """Select the directory for temporary source files."""
        self._temp_dir: Path = temp_dir

    @asynccontextmanager
    async def staged_source(self, data: bytes, suffix: str) -> AsyncGenerator[Path]:
        """Own a unique source path for the duration of preparation and decisions."""
        directory = self._temp_dir
        await asyncio.to_thread(directory.mkdir, parents=True, exist_ok=True)
        source = directory / (uuid.uuid4().hex + suffix)
        await write_to_file_exclusive(source, data)
        del data
        try:
            yield source
        finally:
            await discard_output(source)

    async def prepare_file(
        self, source: Path, *, target_size: int, gif_to_mp4: bool = False
    ) -> PreparedAttachment:
        """Read only a bounded, fitting result and always discard the owned encode."""
        original_size = await get_file_size(source)
        candidate = await encode_delivery_candidate(
            source, target_size, gif_to_mp4=gif_to_mp4
        )
        try:
            final_size = await get_file_size(candidate)
            if final_size <= target_size:
                payload = await finish_owned_task(
                    asyncio.create_task(
                        asyncio.to_thread(self._read, candidate, target_size)
                    )
                )
                if not payload:
                    raise PreparationError(PreparationFailure.ENCODING_FAILED)
                final_size = len(payload)
                if final_size <= target_size:
                    return PreparedAttachment(
                        payload, candidate.suffix.lower(), original_size
                    )
            raise FileTooLargeError(
                final_size, target_size, original_size=original_size
            )
        finally:
            if candidate != source:
                await discard_output(candidate)

    @staticmethod
    def _read(path: Path, limit: int) -> bytes:
        """Read at most one byte beyond the delivery limit."""
        with path.open("rb") as stream:
            return stream.read(limit + 1)
