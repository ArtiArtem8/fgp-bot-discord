"""Media API response models."""

from __future__ import annotations

from typing import Self, override

from pydantic import AliasPath, BaseModel, Field, TypeAdapter

from core.models.enums import Category  # noqa: TC001


class MediaFile(BaseModel):
    """Represents media file details from remote API response."""

    size: int = Field(..., description="File size in bytes")
    hash: str = Field(..., validation_alias="md5")
    url: str
    extension: str = Field(..., validation_alias="ext")


class MediaContent(BaseModel):
    """Normalized media content payload."""

    content_id: int = Field(..., validation_alias="id")
    file: MediaFile
    sample_url: str | None = Field(None, validation_alias=AliasPath("sample", "url"))
    preview_url: str | None = Field(None, validation_alias=AliasPath("preview", "url"))
    rating: str
    tags: dict[str, list[str]] = Field(default_factory=dict, repr=False)


class ContentResponse(BaseModel):
    """Container for list-style media content responses."""

    posts: list[MediaContent]


class Tag(BaseModel):
    """Tag model returned by media API."""

    tag_id: int = Field(..., repr=False, validation_alias="id")
    name: str
    post_count: int = Field(..., repr=False)
    category: Category = Field(..., repr=False)


class TagResponse(list[Tag]):
    """Container for API tag responses, handling multiple formats."""

    @classmethod
    def model_validate(
        cls,
        data: object,
    ) -> Self:
        """Handle both successful list responses and empty-object responses."""
        parsed = TypeAdapter[list[Tag] | dict[str, list[Tag]]](
            list[Tag] | dict[str, list[Tag]]
        ).validate_python(data)
        return cls(parsed.get("tags", []) if isinstance(parsed, dict) else parsed)

    @override
    def __str__(self) -> str:
        """Return newline-separated tag names."""
        return "\n".join([tag.name for tag in self])
