"""Read Discord image attachments and format the current model message."""

from __future__ import annotations

import asyncio
import base64
import mimetypes
from itertools import chain, islice
from typing import TYPE_CHECKING

import discord
from discord import Message

if TYPE_CHECKING:
    from collections.abc import Sequence

    from .provider import ImagePart, TextPart

MAX_IMAGES_PER_REQUEST = 4
MAX_IMAGE_BYTES = 8 * 1024 * 1024


def _image_type(attachment: discord.Attachment) -> str | None:
    declared_type = (attachment.content_type or "").strip().lower()
    if declared_type.startswith("image/"):
        return declared_type
    guessed_type, _ = mimetypes.guess_type(attachment.filename)
    if guessed_type is not None and guessed_type.startswith("image/"):
        return guessed_type
    return None


async def _read_image(attachment: discord.Attachment, mime_type: str) -> str:
    if mime_type not in {"image/jpeg", "image/png", "image/gif", "image/webp"}:
        msg = "Unsupported image type"
        raise ValueError(msg)
    if attachment.size > MAX_IMAGE_BYTES:
        msg = "Image exceeds 8 MiB"
        raise ValueError(msg)
    async with asyncio.timeout(20):
        data = await attachment.read()
    if len(data) > MAX_IMAGE_BYTES:
        msg = "Image exceeds 8 MiB"
        raise ValueError(msg)
    encoded = base64.b64encode(data).decode("ascii")
    return f"data:{mime_type};base64,{encoded}"


async def collect_image_data_urls(message: Message) -> list[str]:
    """Read up to four images from the current and replied-to messages."""
    target = message.reference.resolved if message.reference is not None else None
    referenced = target.attachments if isinstance(target, Message) else ()
    images = (
        (attachment, mime_type)
        for attachment in chain(message.attachments, referenced)
        if (mime_type := _image_type(attachment)) is not None
    )
    return [
        await _read_image(attachment, mime_type)
        for attachment, mime_type in islice(images, MAX_IMAGES_PER_REQUEST)
    ]


def build_user_content(
    *,
    author_name: str,
    user_text: str,
    image_data_urls: Sequence[str],
) -> str | list[TextPart | ImagePart]:
    """Represent the current Discord message with optional inline images."""
    prompt_text = f"Пользователь {author_name} пишет боту: {user_text}"

    if not image_data_urls:
        return prompt_text

    content: list[TextPart | ImagePart] = [
        {"type": "text", "text": prompt_text},
    ]

    content.extend(
        {"type": "image_url", "image_url": {"url": data_url}}
        for data_url in image_data_urls
    )
    return content
