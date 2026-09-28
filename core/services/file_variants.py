"""Resolve stored media variants against the actual filesystem."""

import logging
from pathlib import Path

from core.models import FileRecord
from core.models.file_record import ready_file_path
from utils import get_file_size

logger = logging.getLogger(__name__)


async def available_file_path(record: FileRecord, size_limit: int) -> Path | None:
    """Return an accessible variant whose stored and actual sizes fit the limit."""
    if ready_file_path(record, size_limit) is None:
        return None
    for path, size in (
        (record.file_path, record.file_size),
        (record.converted_path, record.converted_size),
    ):
        if path is None or size is None or not 0 <= size <= size_limit:
            continue
        try:
            actual_size = await get_file_size(path)
        except (FileNotFoundError, NotADirectoryError):
            continue
        except OSError:
            logger.warning("Media candidate unavailable: %s", path, exc_info=True)
            continue
        if actual_size <= size_limit:
            return path
    return None
