"""Media API response models."""

import re
from dataclasses import dataclass, field
from typing import Annotated, Literal
from urllib.parse import urlsplit

from pydantic import (
    AliasPath,
    AwareDatetime,
    BaseModel,
    Field,
    TypeAdapter,
    field_validator,
)

from core.models.enums import Category

_FILE_SIZE = AliasPath("files", "meta", "size")
_FILE_EXT = AliasPath("files", "meta", "ext")
_SOURCE_HOST = re.compile(r"[a-z0-9.-]{1,253}")
type _Count = Annotated[int, Field(strict=True, ge=0, le=2**63 - 1)]
type _Score = Annotated[int, Field(strict=True, ge=-(2**63), le=2**63 - 1)]
type _Extension = Annotated[str, Field(strict=True, pattern=r"^[a-zA-Z0-9]{1,12}$")]
type _PostText = Annotated[str, Field(strict=True)]
type _PostTextList = tuple[_PostText, ...]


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


class _PostIdentity(BaseModel, frozen=True):
    """Identity and rating shared by modern search and detail payloads."""

    content_id: _Count = Field(gt=0, validation_alias="id")
    rating: Literal["s", "q", "e"]


class _PostPayload(_PostIdentity, frozen=True):
    """Fields needed to deliver a post's original."""

    size: _Count = Field(validation_alias=_FILE_SIZE)
    md5: str = Field(
        strict=True,
        pattern=r"^[a-fA-F0-9]{32}$",
        validation_alias=AliasPath("files", "meta", "md5"),
    )
    extension: _Extension = Field(validation_alias=_FILE_EXT)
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


class PostDetails(_PostIdentity, frozen=True):
    """Metadata used by Post Info from the modern extended show response."""

    # The JSON wire format carries an ISO date string, not an epoch or naive date.
    created_at: AwareDatetime | None = None
    size: _Count | None = Field(None, validation_alias=_FILE_SIZE)
    extension: _Extension | None = Field(None, validation_alias=_FILE_EXT)
    width: _Count | None = Field(
        None, validation_alias=AliasPath("files", "original", "width")
    )
    height: _Count | None = Field(
        None, validation_alias=AliasPath("files", "original", "height")
    )
    duration: Annotated[float, Field(strict=True, allow_inf_nan=False, ge=0)] | None = (
        Field(None, validation_alias=AliasPath("files", "meta", "duration"))
    )
    score: _Score | None = Field(
        None, validation_alias=AliasPath("stats", "score", "total")
    )
    up_score: _Count | None = Field(
        None, validation_alias=AliasPath("stats", "score", "up")
    )
    down_score: _Score | None = Field(
        None, validation_alias=AliasPath("stats", "score", "down")
    )
    favorites: _Count | None = Field(
        None, validation_alias=AliasPath("stats", "fav_count")
    )
    comments: _Count | None = Field(
        None, validation_alias=AliasPath("stats", "comment_count")
    )
    uploader_name: _PostText | None = None
    artists: _PostTextList | None = Field(
        None, validation_alias=AliasPath("tags", "artist")
    )
    characters: _PostTextList | None = Field(
        None, validation_alias=AliasPath("tags", "character")
    )
    series: _PostTextList | None = Field(
        None, validation_alias=AliasPath("tags", "copyright")
    )
    species: _PostTextList | None = Field(
        None, validation_alias=AliasPath("tags", "species")
    )
    general_tags: _PostTextList | None = Field(
        None, validation_alias=AliasPath("tags", "general")
    )
    source_sites: _PostTextList | None = Field(None, validation_alias="sources")
    deleted: bool | None = Field(
        None, strict=True, validation_alias=AliasPath("flags", "deleted")
    )

    @field_validator("created_at", mode="before")
    @classmethod
    def _validate_timestamp(cls, value: object) -> object:
        if value is not None and (not isinstance(value, str) or "T" not in value):
            msg = "Post publication date must be an ISO timestamp"
            raise ValueError(msg)
        return value

    @field_validator("source_sites")
    @classmethod
    def _source_hostnames(
        cls, sources: tuple[str, ...] | None
    ) -> tuple[str, ...] | None:
        """Keep distinct HTTP(S) hostnames and discard source URL details."""
        if sources is None:
            return None
        hosts: dict[str, None] = {}
        for source in sources:
            try:
                url = urlsplit(source)
                host = url.hostname
            except ValueError:
                continue
            if (
                url.scheme in ("https", "http")
                and url.username is None
                and host is not None
                and _SOURCE_HOST.fullmatch(host)
            ):
                hosts[host] = None
        return tuple(hosts)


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
