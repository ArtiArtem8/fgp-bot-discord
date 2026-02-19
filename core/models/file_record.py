"""File-domain models."""

from __future__ import annotations

import json
from datetime import datetime  # noqa: TC003
from pathlib import Path  # noqa: TC003
from typing import Any, cast

from pydantic import (
    BaseModel,
    Field,
    field_validator,
)


class GuildUsage(BaseModel):
    """Guild usage counters for a file record."""

    send_count: int = 0
    last_sent: datetime | None = None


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
        if isinstance(value, dict):
            dict_value = cast("dict[str, Any]", value)
            dict_result: dict[str, GuildUsage] = {}
            for key, entry in dict_value.items():
                if isinstance(entry, GuildUsage):
                    dict_result[key] = entry
                    continue
                if isinstance(entry, dict):
                    dict_result[key] = GuildUsage.model_validate(
                        cast("dict[str, Any]", entry),
                    )
                    continue
                msg = f"Unsupported guild_usage item type: {type(entry)!r}"
                raise TypeError(msg)
            return dict_result
        if isinstance(value, str):
            parsed = json.loads(value)
            if not isinstance(parsed, dict):
                msg = "guild_usage JSON must decode to an object"
                raise TypeError(msg)
            parsed_dict = cast("dict[str, Any]", parsed)
            parsed_result: dict[str, GuildUsage] = {}
            for key, entry in parsed_dict.items():
                if not isinstance(entry, dict):
                    msg = "guild_usage JSON must be mapping[str, object]"
                    raise TypeError(msg)
                parsed_result[key] = GuildUsage.model_validate(entry)
            return parsed_result
        msg = f"Unsupported guild_usage payload type: {type(value)!r}"
        raise TypeError(msg)
