"""Describe the current request's time and Discord place as context."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from functools import cache
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import discord

if TYPE_CHECKING:
    from datetime import tzinfo

_LOGGER = logging.getLogger(__name__)
_UTC_OFFSET_LENGTH = 5
_WEEKDAYS = (
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
)


@dataclass(frozen=True, slots=True)
class RequestClock:
    """Time zone and label used to stamp the current request."""

    zone: tzinfo | None = None
    label: str | None = None

    def now(self) -> datetime:
        """Return the current instant in the selected or host-local zone."""
        if self.zone is not None:
            return datetime.now(self.zone)
        return datetime.now().astimezone()

    def stamp(self, moment: datetime) -> str:
        """Format an aware moment as ISO-8601 with a bracketed zone label."""
        local = moment.astimezone(self.zone)
        return (
            f"{local.isoformat(timespec='seconds')}[{_zone_label(self.label, local)}]"
        )


def _zone_label(configured: str | None, moment: datetime) -> str:
    if configured is not None and configured != "":
        return configured
    name = moment.tzname() or ""
    if name and name.isascii():
        return name
    raw_offset = moment.strftime("%z")
    if len(raw_offset) == _UTC_OFFSET_LENGTH:
        return f"UTC{raw_offset[:3]}:{raw_offset[3:]}"
    return "local"


@cache
def resolve_clock(name: str | None) -> RequestClock:
    """Resolve an IANA zone name or keep the host's local zone when absent."""
    if name is None or name == "":
        return RequestClock()
    try:
        zone = ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        _LOGGER.warning(
            "FGP AI time zone %r is unavailable; falling back to local time", name
        )
        return RequestClock()
    return RequestClock(zone=zone, label=name)


def _discord_session(message: discord.Message) -> list[str]:
    """Return harness-style session lines for the Discord message."""
    guild = message.guild
    channel = message.channel
    lines: list[str] = []
    if guild is None:
        lines.append("Server: direct messages")
    else:
        lines.append(f"Server: {guild.name}")
        channel_name = getattr(channel, "name", None)
        if isinstance(channel_name, str) and channel_name:
            lines.append(f"Channel: #{channel_name}")
        if isinstance(channel, discord.Thread):
            parent = channel.parent
            parent_name = getattr(parent, "name", None) if parent is not None else None
            if isinstance(parent_name, str) and parent_name:
                lines.append(f"Thread: {channel.name} (parent channel #{parent_name})")
    lines.append(f"Channel type: {type(channel).__name__}")
    lines.append(f"Message author: {message.author.display_name}")
    return lines


def build_runtime_context(
    message: discord.Message, *, clock: RequestClock, now: datetime | None = None
) -> str:
    """Render harness-style system reminders for the current request."""
    instant = now if now is not None else clock.now()
    zone_label = _zone_label(clock.label, instant)
    lines = [
        "<system-reminder>",
        f"Time sampled while preparing this request: {clock.stamp(instant)}",
        f"Request time zone: {zone_label}",
        "Interpret otherwise-unqualified dates and times in this zone.",
        f"Current date: {instant:%Y-%m-%d}",
        f"Day of week: {_WEEKDAYS[instant.weekday()]}",
        "</system-reminder>",
        "<system-reminder>",
        "The following information describes the current Discord request:",
        "",
        *_discord_session(message),
    ]
    created = getattr(message, "created_at", None)
    if isinstance(created, datetime):
        lines.append(f"Message sent: {clock.stamp(created)}")
    lines.extend(
        [
            "</system-reminder>",
            "<system-reminder>",
            "Link style: include links rarely and only when relevant, at most 1-2.",
            "Format them as Discord masked links: [label](https://example.com).",
            "Never output bare URL lists or raw links.",
            "</system-reminder>",
        ]
    )
    return "\n".join(lines)
