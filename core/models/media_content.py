"""Media API response models."""

from dataclasses import dataclass, field
from typing import Literal
from urllib.parse import urlsplit

from pydantic import AliasPath, BaseModel, Field, TypeAdapter, field_validator

from core.models.enums import Category


@dataclass(frozen=True, slots=True)
class MediaFile:
    """Downloadable original with the metadata used by media delivery."""

    size: int
    hash: str
    url: str = field(repr=False)
    extension: str


@dataclass(frozen=True, slots=True)
class MediaContent:
    """Normalized media content payload."""

    content_id: int
    file: MediaFile
    rating: Literal["s", "q", "e"]


def is_media_url(url: str) -> bool:
    """Check for an absolute HTTPS URL without embedded credentials."""
    try:
        parsed = urlsplit(url)
        return (
            parsed.scheme == "https"
            and bool(parsed.hostname)
            and parsed.username is None
            and (parsed.port is None or parsed.port > 0)
        )
    except ValueError:
        return False


class _PostPayload(BaseModel):
    """Fields consumed from one post in the remote response."""

    content_id: int = Field(strict=True, gt=0, validation_alias="id")
    rating: Literal["s", "q", "e"]
    size: int = Field(
        strict=True, ge=0, validation_alias=AliasPath("files", "meta", "size")
    )
    md5: str = Field(
        strict=True,
        pattern=r"^[a-fA-F0-9]{32}$",
        validation_alias=AliasPath("files", "meta", "md5"),
    )
    extension: str = Field(
        strict=True,
        pattern=r"^[a-zA-Z0-9]+$",
        validation_alias=AliasPath("files", "meta", "ext"),
    )
    original_url: str | None = Field(
        strict=True, validation_alias=AliasPath("files", "original", "url")
    )

    @field_validator("original_url")
    @classmethod
    def _validate_original_url(cls, url: str | None) -> str | None:
        if url is not None and not is_media_url(url):
            msg = "Original URL must be an absolute HTTPS URL without credentials"
            raise ValueError(msg)
        return url


_POST_LIST = TypeAdapter[list[_PostPayload]](list[_PostPayload])
_CATEGORY_ID = TypeAdapter[int](int)


def parse_posts(data: object) -> list[MediaContent]:
    """Validate the response and retain posts with a downloadable original."""
    posts: list[MediaContent] = []
    for item in _POST_LIST.validate_python(data, strict=True):
        if item.original_url is None:
            continue
        posts.append(
            MediaContent(
                content_id=item.content_id,
                file=MediaFile(
                    size=item.size,
                    hash=item.md5,
                    url=item.original_url,
                    extension=item.extension,
                ),
                rating=item.rating,
            )
        )
    return posts


class Tag(BaseModel):
    """Tag model returned by media API."""

    tag_id: int = Field(..., strict=True, gt=0, repr=False, validation_alias="id")
    name: str = Field(strict=True)
    post_count: int = Field(..., strict=True, ge=0, repr=False)
    category: Category = Field(..., repr=False)

    @field_validator("category", mode="before")
    @classmethod
    def _validate_category_id(cls, value: object) -> int:
        return _CATEGORY_ID.validate_python(value, strict=True)
