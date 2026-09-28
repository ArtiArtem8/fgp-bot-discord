"""File-domain models."""

from __future__ import annotations

from datetime import datetime  # noqa: TC003
from pathlib import Path  # noqa: TC003

from pydantic import (
    BaseModel,
    Field,
    TypeAdapter,
    field_validator,
)


class GuildUsage(BaseModel):
    """Guild usage counters for a file record."""

    send_count: int = 0
    last_sent: datetime | None = None


_GUILD_USAGE_ADAPTER = TypeAdapter(dict[str, GuildUsage])


class FileRecord(BaseModel):
    """Represents a local file record stored in SQLite."""

    id: int | None = None
    file_hash: str
    file_path: Path
    file_size: int
    converted_path: Path | None = None
    converted_hash: str | None = None
    converted_size: int | None = None
    category: str = "meme"
    guild_usage: dict[str, GuildUsage] = Field(default_factory=dict)  # legacy
    created_at: datetime

    @field_validator("guild_usage", mode="before")
    @classmethod
    def validate_guild_usage(cls, value: object) -> dict[str, GuildUsage]:
        """Accept dict/JSON-string payload and normalize into GuildUsage map."""
        if value is None or value == "":
            return {}
        if isinstance(value, str):
            return _GUILD_USAGE_ADAPTER.validate_json(value)
        return _GUILD_USAGE_ADAPTER.validate_python(value)


def ready_file_path(record: FileRecord, size_limit: int) -> Path | None:
    """Select an original or complete conversion within the delivery size limit.

    :param record: Stored metadata; existence is checked by the I/O boundary.
    :param size_limit: Maximum accepted number of bytes, inclusive.
    :return: Selected path, or None when no representation is ready.
    """
    if 0 <= record.file_size <= size_limit:
        return record.file_path
    if (
        record.converted_path is not None
        and record.converted_hash
        and record.converted_size is not None
        and 0 <= record.converted_size <= size_limit
    ):
        return record.converted_path
    return None
