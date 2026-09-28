"""File-domain models."""

from __future__ import annotations

from datetime import datetime  # noqa: TC003
from pathlib import Path  # noqa: TC003
from typing import Annotated, ClassVar

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
)

type ContentHash = Annotated[
    str, Field(strict=True, min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
]


class FileConversion(BaseModel):
    """A complete immutable conversion; absence is represented by None.

    New content uses SHA-256. Existing opaque ASCII identifiers remain readable
    for compatibility with imported libraries; empty or unsafe identifiers fail.
    """

    model_config: ClassVar[ConfigDict] = ConfigDict(
        strict=True, frozen=True, extra="forbid"
    )
    file_path: Path
    file_hash: ContentHash
    file_size: int = Field(ge=0, le=2**63 - 1)


class GuildUsage(BaseModel):
    """Guild usage counters for a file record."""

    model_config: ClassVar[ConfigDict] = ConfigDict(
        strict=True, validate_assignment=True
    )
    send_count: int = Field(default=0, ge=0, le=2**63 - 1)
    last_sent: datetime | None = None


class FileRecord(BaseModel):
    """Represents a local file record stored in SQLite."""

    model_config: ClassVar[ConfigDict] = ConfigDict(
        strict=True, validate_assignment=True, extra="forbid"
    )
    id: int | None = Field(default=None, gt=0)
    file_hash: ContentHash
    file_path: Path
    file_size: int = Field(ge=0, le=2**63 - 1)
    conversion: FileConversion | None = None
    category: str = "meme"
    created_at: datetime

    @field_validator("category")
    @classmethod
    def validate_category(cls, value: str) -> str:
        """Reject unsupported library categories before any filesystem effects."""
        if value not in {"meme", "private"}:
            msg = "Unsupported media category"
            raise ValueError(msg)
        return value

    @property
    def converted_path(self) -> Path | None:
        """Return the path only when complete conversion metadata exists."""
        return self.conversion.file_path if self.conversion else None

    @property
    def converted_hash(self) -> str | None:
        """Return the converted content identity."""
        return self.conversion.file_hash if self.conversion else None

    @property
    def converted_size(self) -> int | None:
        """Return the converted byte count."""
        return self.conversion.file_size if self.conversion else None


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
