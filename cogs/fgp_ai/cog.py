"""Route Discord events through FGP AI's context, memory and provider."""

from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict
from typing import TYPE_CHECKING, override
from weakref import WeakValueDictionary

import aiohttp
import discord
from discord.ext import commands

from .context import GuildHistory, recent_context
from .prompt import SystemPrompt
from .provider import ChatClient
from .runtime_context import build_runtime_context, current_time, resolve_timezone
from .text import split_for_discord
from .triggers import TRIGGER_RE, parse_trigger_body
from .views import ContextSettingsView
from .vision import build_user_content, collect_image_data_urls

if TYPE_CHECKING:
    from datetime import tzinfo

    from .memory import DialogueMemory
    from .provider import LLMMessage
    from .settings import AISettings, ContextOptions
    from .triggers import ChatAction, TriggerAction

_LOGGER = logging.getLogger(__name__)
_MAX_CONTEXT_PREFERENCES = 256


async def _reply(message: discord.Message, text: str) -> discord.Message:
    return await message.reply(
        text,
        mention_author=False,
        silent=True,
        allowed_mentions=discord.AllowedMentions.none(),
    )


async def _send_reply(message: discord.Message, text: str) -> None:
    previous = message
    for chunk in split_for_discord(text):
        previous = await _reply(previous, chunk)


class FGPAICog(commands.Cog):
    """Handle the existing FGP text commands and fill model context."""

    def __init__(self, settings: AISettings, memory: DialogueMemory) -> None:
        """Compose the extension with its validated configuration and loaded memory."""
        self._settings: AISettings = settings
        self._memory: DialogueMemory = memory
        self._client: ChatClient = ChatClient(settings)
        self._prompt: SystemPrompt = SystemPrompt(settings.prompt_file)
        self._guild_history: GuildHistory = GuildHistory()
        self._channel_locks: WeakValueDictionary[int, asyncio.Lock] = (
            WeakValueDictionary()
        )
        self._preferences: OrderedDict[tuple[int, int], ContextOptions] = OrderedDict()
        self._timezone: tzinfo | None = resolve_timezone(settings.timezone)

    @override
    async def cog_unload(self) -> None:
        """Release the provider session when Discord removes this cog."""
        await self._client.close()

    @commands.Cog.listener()
    async def on_raw_message_delete(
        self, payload: discord.RawMessageDeleteEvent
    ) -> None:
        """Remove deleted entries from the cached server context."""
        self._guild_history.discard((payload.message_id,))

    @commands.Cog.listener()
    async def on_raw_bulk_message_delete(
        self, payload: discord.RawBulkMessageDeleteEvent
    ) -> None:
        """Remove a batch of deleted entries from the cached server context."""
        self._guild_history.discard(payload.message_ids)

    @commands.Cog.listener()
    async def on_raw_message_edit(self, payload: discord.RawMessageUpdateEvent) -> None:
        """Discard the outdated version of an edited message."""
        self._guild_history.discard((payload.message_id,))

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message) -> None:
        """Route FGP triggers and serialize dialogue operations per channel."""
        self._guild_history.remember(message)
        if message.author.bot:
            return
        match = TRIGGER_RE.fullmatch(message.content)
        if match is None:
            return
        action = parse_trigger_body(
            match.group(1), context_default=self._settings.use_context
        )
        lock = self._channel_locks.setdefault(message.channel.id, asyncio.Lock())
        async with lock:
            await self._handle(message, action)

    async def _handle(self, message: discord.Message, action: TriggerAction) -> None:
        channel = message.channel.id
        match action["kind"]:
            case "error":
                _ = await _reply(message, action["message"])
            case "settings":
                await self._show_settings(message)
            case "show_memory":
                await _send_reply(message, self._memory.describe(channel))
            case "clear_memory":
                had_memory = self._memory.clear(channel)
                text = (
                    "Память по каналу очищена."
                    if had_memory
                    else "Память и так была пустая."
                )
                await self._confirm_memory_change(message, text)
            case "forget_items":
                removed, invalid = self._memory.forget(channel, action["indices"])
                parts: list[str] = []
                if removed:
                    parts.append("Удалил записи: " + ", ".join(map(str, removed)) + ".")
                if invalid:
                    parts.append(
                        "Пропущены номера: " + ", ".join(map(str, invalid)) + "."
                    )
                await self._confirm_memory_change(message, " ".join(parts))
            case "chat":
                await self._converse(message, action)

    async def _confirm_memory_change(self, message: discord.Message, text: str) -> None:
        if not await self._memory.persist():
            text += (
                " Изменение действует до перезапуска: файл памяти сохранить не удалось."
            )
        _ = await _reply(message, text)

    def _options(self, key: tuple[int, int]) -> ContextOptions:
        options = self._preferences.get(key)
        if options is None:
            return self._settings.context_options
        self._preferences.move_to_end(key)
        return options

    async def _show_settings(self, message: discord.Message) -> None:
        key = (message.channel.id, message.author.id)

        def get_options() -> ContextOptions:
            return self._options(key)

        def set_options(options: ContextOptions) -> None:
            self._preferences[key] = options
            self._preferences.move_to_end(key)
            if len(self._preferences) > _MAX_CONTEXT_PREFERENCES:
                _ = self._preferences.popitem(last=False)

        view = ContextSettingsView(
            key[1], get_options, set_options, guild_available=message.guild is not None
        )
        try:
            view.message = await message.reply(
                view.description(),
                view=view,
                mention_author=False,
                allowed_mentions=discord.AllowedMentions.none(),
            )
        except BaseException:
            view.stop()
            raise

    async def _converse(self, message: discord.Message, action: ChatAction) -> None:
        key = (message.channel.id, message.author.id)
        options = self._options(key)
        async with message.channel.typing():
            try:
                messages = await self._model_messages(message, action, options)
                answer = await self._client.complete(messages)
            except (
                aiohttp.ClientError,
                discord.HTTPException,
                OSError,
                RuntimeError,
                ValueError,
            ) as error:
                _LOGGER.warning("FGP AI request failed (%s)", type(error).__name__)
                _ = await _reply(
                    message, "Модель сейчас недоступна. Попробуйте ещё раз."
                )
                return

        await _send_reply(message, answer)
        if action["use_context"] and options.dialogue:
            question = f"{message.author.display_name}: {action['user_text']}"
            self._memory.add_exchange(key[0], question, answer)
            if self._settings.save_memory:
                _ = await self._memory.persist()

    async def _model_messages(
        self, message: discord.Message, action: ChatAction, options: ContextOptions
    ) -> list[LLMMessage]:
        prompt = await self._prompt.current()
        runtime = build_runtime_context(message, now=current_time(self._timezone))
        messages: list[LLMMessage] = [
            {"role": "system", "content": f"{prompt}\n\n{runtime}"}
        ]
        if action["use_context"]:
            if options.channel or options.guild:
                history = await recent_context(message, options, self._guild_history)
                messages.append(
                    {
                        "role": "user",
                        "content": (
                            f"История Discord приведена для справки.\n{history}"
                        ),
                    }
                )
            if options.dialogue:
                messages.extend(
                    {"role": turn["role"], "content": turn["content"]}
                    for turn in self._memory.turns(message.channel.id)
                )
        images = await collect_image_data_urls(message) if options.vision else []
        messages.append(
            {
                "role": "user",
                "content": build_user_content(
                    author_name=message.author.display_name,
                    user_text=action["user_text"],
                    image_data_urls=images,
                ),
            }
        )
        return messages
