"""Collect recent Discord text within channel and server permissions."""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING

import discord
from discord import Message

from .text import shorten

if TYPE_CHECKING:
    from collections.abc import Collection
    from datetime import datetime

    from .settings import ContextOptions

logger = logging.getLogger(__name__)
MAX_RECENT_MESSAGES = 14
RECENT_CONTEXT_AGE = timedelta(minutes=30)
MAX_GUILD_CONTEXT_MESSAGES = 14
MAX_CACHED_GUILD_MESSAGES = 300


@dataclass(frozen=True, slots=True)
class RecentGuildMessage:
    """Bounded text snapshot; attachments and Discord objects are not retained."""

    guild_id: int
    channel_id: int
    message_id: int
    created_at: datetime
    author_name: str
    content: str


def _is_public_context_channel(channel: discord.TextChannel) -> bool:
    """Exclude restricted rooms, including explicit role or member denials."""
    if not _can_read(channel.permissions_for(channel.guild.default_role)):
        return False
    if any(
        overwrite.view_channel is False or overwrite.read_message_history is False
        for overwrite in channel.overwrites.values()
    ):
        return False
    bot_member = channel.guild.me
    return _can_read(channel.permissions_for(bot_member))


def _can_read(permissions: discord.Permissions) -> bool:
    return permissions.view_channel and permissions.read_message_history


def _visible_source(
    channel: discord.abc.GuildChannel | discord.Thread | None,
    author: discord.Member,
    *,
    allow_nsfw: bool,
) -> discord.TextChannel | None:
    if (
        isinstance(channel, discord.TextChannel)
        and _is_public_context_channel(channel)
        and _can_read(channel.permissions_for(author))
        and (allow_nsfw or not channel.is_nsfw())
    ):
        return channel
    return None


class GuildHistory:
    """Keep a bounded cache of public-server text and recheck permissions on use."""

    def __init__(self) -> None:
        """Initialize the cache without querying Discord."""
        self._recent_guild_messages: deque[RecentGuildMessage] = deque(
            maxlen=MAX_CACHED_GUILD_MESSAGES
        )

    def remember(self, message: Message) -> None:
        """Collect bounded public text for opt-in context from this server only."""
        if message.guild is None or not isinstance(
            message.channel, discord.TextChannel
        ):
            return
        if not _is_public_context_channel(message.channel):
            return
        self._recent_guild_messages.append(
            RecentGuildMessage(
                guild_id=message.guild.id,
                channel_id=message.channel.id,
                message_id=message.id,
                created_at=message.created_at,
                author_name=shorten(message.author.display_name, 80),
                content=shorten(message.content or "[вложение]", 220),
            )
        )

    def for_message(self, message: Message) -> list[str]:
        """Recheck visibility and NSFW boundaries when reading cached text."""
        if message.guild is None or not isinstance(message.author, discord.Member):
            return []
        destination_nsfw = (
            isinstance(message.channel, (discord.TextChannel, discord.Thread))
            and message.channel.is_nsfw()
        )
        entries: list[str] = []
        cutoff = message.created_at - RECENT_CONTEXT_AGE
        for entry in reversed(self._recent_guild_messages):
            if (
                entry.guild_id != message.guild.id
                or entry.channel_id == message.channel.id
                or not cutoff <= entry.created_at < message.created_at
            ):
                continue
            channel = _visible_source(
                message.guild.get_channel(entry.channel_id),
                message.author,
                allow_nsfw=destination_nsfw,
            )
            if channel is None:
                continue
            entries.append(f"- #{channel.name}, {entry.author_name}: {entry.content}")
            if len(entries) == MAX_GUILD_CONTEXT_MESSAGES:
                break
        entries.reverse()
        return entries

    def discard(self, message_ids: Collection[int]) -> None:
        """Remove stale snapshots after Discord edits or deletions."""
        self._recent_guild_messages = deque(
            (
                entry
                for entry in self._recent_guild_messages
                if entry.message_id not in message_ids
            ),
            maxlen=MAX_CACHED_GUILD_MESSAGES,
        )


def _describe_location(message: Message) -> list[str]:
    guild_name = message.guild.name if message.guild is not None else "ЛС"
    channel = message.channel
    channel_name = getattr(channel, "name", None) or "unknown-channel"
    lines = [
        f"Сервер: {guild_name}",
        f"Канал: #{channel_name}",
        f"Тип канала: {type(channel).__name__}",
    ]

    if isinstance(message.channel, discord.Thread):
        parent_name = getattr(message.channel.parent, "name", None) or "unknown-parent"
        lines.append(f"Тред: {message.channel.name}")
        lines.append(f"Родительский канал треда: #{parent_name}")

    lines.append(f"Автор текущего сообщения: {message.author.display_name}")

    ref = message.reference.resolved if message.reference is not None else None
    if isinstance(ref, Message):
        excerpt = shorten(ref.content, 200)
        lines.append(
            f"Это ответ на сообщение {ref.author.display_name}: {excerpt}",
        )
    return lines


def _channel_line(message: Message) -> str:
    content = message.content.strip()
    if not content:
        if message.attachments:
            content = "[вложение]"
        elif message.embeds:
            content = "[вставка]"
        else:
            content = "[без текста]"
    return f"- {message.author.display_name}: {shorten(content, 220)}"


async def _channel_history(message: Message) -> list[str]:
    try:
        async with asyncio.timeout(10):
            history = [
                _channel_line(entry)
                async for entry in message.channel.history(
                    limit=MAX_RECENT_MESSAGES,
                    before=message,
                    after=message.created_at - RECENT_CONTEXT_AGE,
                    oldest_first=False,
                )
            ]
    except (discord.HTTPException, TimeoutError, OSError) as error:
        logger.warning("Failed to read channel history (%s)", type(error).__name__)
        return ["История канала недоступна для этого запроса."]
    if not history:
        return []
    return ["Недавние сообщения в канале:", *reversed(history)]


async def recent_context(
    message: Message, options: ContextOptions, guild_history: GuildHistory
) -> str:
    """Read selected recent sources without scanning every guild channel."""
    lines = _describe_location(message)
    if options.channel:
        lines.extend(await _channel_history(message))

    if options.guild:
        guild_lines = guild_history.for_message(message)
        if guild_lines:
            lines.append("Недавние сообщения из других общедоступных каналов сервера:")
            lines.extend(guild_lines)

    return "\n".join(lines)
