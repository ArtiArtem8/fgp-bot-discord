"""Describe the current request's time and Discord location for the model."""

from __future__ import annotations

import logging
from datetime import datetime
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import discord

if TYPE_CHECKING:
    from datetime import tzinfo

_LOGGER = logging.getLogger(__name__)
_UTC_OFFSET_LENGTH = 5
_MONTHS = (
    "января",
    "февраля",
    "марта",
    "апреля",
    "мая",
    "июня",
    "июля",
    "августа",
    "сентября",
    "октября",
    "ноября",
    "декабря",
)
_WEEKDAYS = (
    "понедельник",
    "вторник",
    "среда",
    "четверг",
    "пятница",
    "суббота",
    "воскресенье",
)


def resolve_timezone(name: str | None) -> tzinfo | None:
    """Resolve an IANA zone name or keep the host's local zone when absent."""
    if name is None or name == "":
        return None
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        _LOGGER.warning(
            "FGP AI time zone %r is unavailable; falling back to local time", name
        )
        return None


def current_time(zone: tzinfo | None) -> datetime:
    """Return an aware current instant in the selected or host-local zone."""
    if zone is not None:
        return datetime.now(zone)
    return datetime.now().astimezone()


def _format_moment(moment: datetime) -> str:
    raw_offset = moment.strftime("%z")
    offset = (
        f"UTC{raw_offset[:3]}:{raw_offset[3:]}"
        if len(raw_offset) == _UTC_OFFSET_LENGTH
        else "UTC"
    )
    return (
        f"{moment.day} {_MONTHS[moment.month - 1]} {moment.year}, "
        f"{moment:%H:%M:%S} ({offset}), {_WEEKDAYS[moment.weekday()]}"
    )


def _discord_place(message: discord.Message) -> str:
    guild = message.guild
    if guild is None:
        return "личные сообщения"
    channel = message.channel
    parts = [f"сервер «{guild.name}»"]
    channel_name = getattr(channel, "name", None)
    if isinstance(channel_name, str) and channel_name:
        parts.append(f"канал #{channel_name}")
    if isinstance(channel, discord.Thread):
        parent = channel.parent
        parent_name = getattr(parent, "name", None) if parent is not None else None
        if isinstance(parent_name, str) and parent_name:
            parts.append(f"тред в канале #{parent_name}")
    return ", ".join(parts)


def build_runtime_context(message: discord.Message, *, now: datetime) -> str:
    """Render fresh time and place metadata for the current model request.

    :param message: Discord message the model is answering.
    :param now: Aware instant at which the model request is assembled.
    :return: Service block appended to the system prompt for this request.
    """
    lines = ["[Служебный контекст запроса — актуально на момент ответа]"]
    lines.append(f"Сейчас: {_format_moment(now)}.")
    created = getattr(message, "created_at", None)
    if isinstance(created, datetime):
        local_created = created.astimezone(now.tzinfo)
        lines.append(f"Сообщение отправлено: {_format_moment(local_created)}.")
    lines.append(f"Место: {_discord_place(message)}.")
    lines.append(f"Автор сообщения: {message.author.display_name}.")
    lines.append("Используй эти данные для вопросов про время, дату и место.")
    lines.append("Ссылки давай редко и только по делу, максимум 1-2.")
    lines.append("Оформляй так: [короткая подпись](https://...), без голых URL.")
    return "\n".join(lines)
