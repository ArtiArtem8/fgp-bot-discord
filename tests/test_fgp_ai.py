"""Integration tests for FGP AI with controlled Discord and model boundaries."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta, timezone
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, Mock

import discord
import pytest
from aiohttp import web
from discord.ext import commands
from pydantic import JsonValue, TypeAdapter

import cogs.fgp_ai as extension
from cogs.fgp_ai import provider
from cogs.fgp_ai.cog import FGPAICog
from cogs.fgp_ai.context import GuildHistory, recent_context
from cogs.fgp_ai.memory import DialogueMemory
from cogs.fgp_ai.prompt import DEFAULT_SYSTEM_PROMPT
from cogs.fgp_ai.provider import ChatClient, LLMMessage, decode_reply
from cogs.fgp_ai.runtime_context import RequestClock, build_runtime_context
from cogs.fgp_ai.settings import AISettings, ContextOptions, Provider, ProviderConfig
from cogs.fgp_ai.text import CHUNK_SOFT_LIMIT, split_for_discord
from cogs.fgp_ai.views import ContextSettingsView, ContextToggleButton
from cogs.fgp_ai.vision import (
    MAX_IMAGE_BYTES,
    build_user_content,
    collect_image_data_urls,
)
from tests.doubles import InteractionHarness, double

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Sequence
    from pathlib import Path


@asynccontextmanager
async def _typing() -> AsyncGenerator[None]:
    yield


@dataclass(slots=True)
class Replies:
    """Collect the text and view sent across the Discord boundary."""

    texts: list[str] = field(default_factory=list)
    views: list[discord.ui.View] = field(default_factory=list)

    async def send(
        self, text: str, *, view: discord.ui.View | None = None, **_kwargs: object
    ) -> discord.Message:
        """Record a reply and return a message that can accept an edit."""
        self.texts.append(text)
        if view is not None:
            self.views.append(view)
        return double(discord.Message, reply=self.send, edit=AsyncMock())


def _message(text: str, reply: Replies) -> discord.Message:
    return double(
        discord.Message,
        content=text,
        author=double(discord.User, id=7, display_name="tester", bot=False),
        channel=double(discord.DMChannel, id=17, typing=_typing),
        guild=None,
        reference=None,
        attachments=[],
        reply=reply.send,
    )


@pytest.fixture(name="ai")
async def ai_fixture(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[FGPAICog]:
    """Load the normal extension entry point with local settings and test storage."""
    monkeypatch.setattr(extension, "DATA_DIR", tmp_path)
    monkeypatch.setenv("FGP_AI_PROMPT_FILE", str(tmp_path / "prompt.txt"))
    monkeypatch.setenv("FGP_AI_LLM_PROVIDER", "kobold")
    monkeypatch.setenv("FGP_AI_CONTEXT_BY_DEFAULT", "true")
    monkeypatch.setenv("FGP_AI_DIALOGUE_CONTEXT", "true")
    monkeypatch.setenv("FGP_AI_CHANNEL_CONTEXT", "false")
    monkeypatch.setenv("FGP_AI_GUILD_CONTEXT", "false")
    monkeypatch.setenv("FGP_AI_VISION_ENABLED", "true")
    monkeypatch.setenv("FGP_AI_SAVE_MEMORY_BY_DEFAULT", "true")
    monkeypatch.setenv("FGP_AI_WEB_SEARCH", "false")
    bot = commands.Bot(command_prefix="!", intents=discord.Intents.none())
    try:
        await extension.setup(bot)
        cog = bot.get_cog("FGPAICog")
        assert isinstance(cog, FGPAICog)
        yield cog
    finally:
        await bot.close()


def test_invalid_provider_configuration(*, monkeypatch: pytest.MonkeyPatch) -> None:
    """An unknown provider or missing key fails at startup."""
    monkeypatch.setenv("FGP_AI_LLM_PROVIDER", "unknown")
    with pytest.raises(ValueError, match="FGP_AI_LLM_PROVIDER"):
        _ = AISettings.from_env()
    monkeypatch.setenv("FGP_AI_LLM_PROVIDER", "deepseek")
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    with pytest.raises(ValueError, match="DEEPSEEK_API_KEY"):
        _ = AISettings.from_env()


def _system_text(messages: Sequence[LLMMessage]) -> str:
    content = messages[0]["content"]
    assert isinstance(content, str)
    return content


async def test_next_discord_request_uses_edited_prompt(
    *, ai: FGPAICog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An edit takes effect immediately and bad saves keep the previous prompt."""
    requests: list[list[LLMMessage]] = []

    async def complete(_client: ChatClient, messages: Sequence[LLMMessage]) -> str:
        requests.append(list(messages))
        return "answer"

    monkeypatch.setattr(ChatClient, "complete", complete)
    reply = Replies()
    prompt = tmp_path / "prompt.txt"
    await ai.on_message(_message("ФГП первый вопрос", reply))
    first = _system_text(requests[-1])
    assert first.startswith(DEFAULT_SYSTEM_PROMPT)
    assert "Time sampled while preparing this request:" in first
    _ = prompt.write_text("custom prompt", encoding="utf-8-sig")
    await ai.on_message(_message("ФГП следующий вопрос", reply))
    assert requests[-1][0]["role"] == "system"
    assert _system_text(requests[-1]).startswith("custom prompt")
    assert requests[-1][2] == {"role": "assistant", "content": "answer"}

    for invalid in (b" ", b"\xff", b"x" * (16 * 1024 + 1)):
        _ = prompt.write_bytes(invalid)
        await ai.on_message(_message("ФГП без контекста: проверка", reply))
        assert _system_text(requests[-1]).startswith("custom prompt")
        assert len(requests[-1]) == 2

    _ = prompt.write_text("fixed prompt", encoding="utf-8")
    await ai.on_message(_message("ФГП без контекста: повтор", reply))
    assert _system_text(requests[-1]).startswith("fixed prompt")
    prompt.unlink()
    await ai.on_message(_message("ФГП без контекста: ещё вопрос", reply))
    assert _system_text(requests[-1]).startswith("fixed prompt")


async def test_text_commands_manage_persisted_dialogue(
    *, ai: FGPAICog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The existing commands read and change the same channel snapshot."""
    complete = AsyncMock(return_value="answer")
    monkeypatch.setattr(ChatClient, "complete", complete)
    reply = Replies()
    for text in (
        "hello",
        "ФГП",
        "ФГП без контекста",
        "ФГП используй контекст: вопрос",
        "ФГП память",
        "ФГП забудь 2, 2, 9",
    ):
        await ai.on_message(_message(text, reply))
    complete.assert_awaited_once()
    text = reply.texts[-1]
    assert "2" in text
    assert "9" in text
    memory = DialogueMemory(tmp_path / "fgp_ai_memory.json")
    await memory.load()
    assert memory.turns(17) == ({"role": "user", "content": "tester: вопрос"},)
    await ai.on_message(_message("ФГП забудь контекст", reply))
    await memory.load()
    assert not memory.turns(17)


async def test_context_panel_only_changes_its_author_settings(
    *, ai: FGPAICog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A context toggle affects later requests from its owner in the same chat."""
    complete = AsyncMock(return_value="answer")
    monkeypatch.setattr(ChatClient, "complete", complete)
    reply = Replies()
    await ai.on_message(_message("ФГП настройки", reply))
    view = reply.views[-1]
    assert isinstance(view, ContextSettingsView)
    owner = InteractionHarness()
    monkeypatch.setattr(owner.interaction, "user", double(discord.User, id=7))
    intruder = InteractionHarness()
    toggles = {
        item.source: item
        for item in view.children
        if isinstance(item, ContextToggleButton)
    }
    try:
        assert toggles["guild"].disabled
        await toggles["dialogue"].callback(intruder.interaction)
        intruder.respond.assert_awaited_once()
        assert view.get_options().dialogue
        for source in ("dialogue", "channel", "vision"):
            await toggles[source].callback(owner.interaction)
        assert view.get_options() == ContextOptions(
            dialogue=False, channel=True, guild=False, vision=False
        )
        await view.on_timeout()
    finally:
        view.stop()


async def test_corrupt_memory_is_preserved(*, tmp_path: Path) -> None:
    """A bad snapshot cannot be silently replaced by an empty history."""
    path = tmp_path / "fgp_ai_memory.json"
    _ = path.write_bytes(b'{"17": [')
    memory = DialogueMemory(path)
    await memory.load()
    assert not memory.turns(17)
    memory.add_exchange(17, "question", "answer")
    assert not await memory.persist()
    assert path.read_bytes() == b'{"17": ['


async def test_provider_failure_does_not_expose_details_or_save_exchange(
    *, ai: FGPAICog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed model request reports a retryable error and leaves memory alone."""
    monkeypatch.setattr(
        ChatClient,
        "complete",
        AsyncMock(side_effect=RuntimeError("private provider details")),
    )
    replies = Replies()
    await ai.on_message(_message("ФГП вопрос", replies))
    assert len(replies.texts) == 1
    assert "private provider details" not in replies.texts[0]
    assert not (tmp_path / "fgp_ai_memory.json").exists()


async def test_vision_includes_current_and_reply_images_only() -> None:
    """Image count and size checks apply before model upload."""
    image = double(
        discord.Attachment,
        filename="image.png",
        content_type=None,
        size=3,
        read=AsyncMock(return_value=b"png"),
    )
    text = double(discord.Attachment, filename="notes.txt", content_type="text/plain")
    target = double(discord.Message, attachments=[image] * 4)
    message = double(
        discord.Message,
        attachments=[text, image],
        reference=double(discord.MessageReference, resolved=target),
    )
    urls = await collect_image_data_urls(message)
    assert urls == ["data:image/png;base64,cG5n"] * 4
    content = build_user_content(
        author_name="tester", user_text="what do you see?", image_data_urls=urls
    )
    assert isinstance(content, list)
    assert content[0]["type"] == "text"
    assert content[1:] == [
        {"type": "image_url", "image_url": {"url": url}} for url in urls
    ]
    read = AsyncMock()
    large = double(
        discord.Attachment,
        filename="large.png",
        content_type="image/png",
        size=MAX_IMAGE_BYTES + 1,
        read=read,
    )
    with pytest.raises(ValueError, match="8 MiB"):
        _ = await collect_image_data_urls(
            double(discord.Message, attachments=[large], reference=None)
        )
    read.assert_not_awaited()


@pytest.mark.parametrize("backend", ["deepseek", "kobold"])
async def test_chat_completion_contract(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    unused_tcp_port: int,
    backend: Provider,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The real HTTP boundary sends the right credentials and provider parameters."""
    caplog.set_level(logging.INFO, logger="cogs.fgp_ai.provider")
    captured: list[tuple[str | None, JsonValue]] = []
    status = 200

    async def reply(request: web.Request) -> web.Response:
        data = TypeAdapter[JsonValue](JsonValue).validate_json(await request.read())
        captured.append((request.headers.get("Authorization"), data))
        return web.json_response(
            {"choices": [{"message": {"content": "<think>hidden</think>answer"}}]},
            status=status,
        )

    app = web.Application()
    _ = app.router.add_post("/chat", reply)
    runner = web.AppRunner(app)
    await runner.setup()
    monkeypatch.setattr(
        provider,
        "DEEPSEEK_URL" if backend == "deepseek" else "KOBOLD_URL",
        f"http://127.0.0.1:{unused_tcp_port}/chat",
    )
    settings = AISettings(
        provider=ProviderConfig(name=backend, model="model-name", api_key="test-key"),
        prompt_file=tmp_path / "prompt.txt",
        use_context=False,
        context_options=ContextOptions(),
        save_memory=False,
        web_search=backend == "deepseek",
    )
    client = ChatClient(settings)
    messages: list[LLMMessage] = [{"role": "user", "content": "hello"}]
    try:
        await web.TCPSite(runner, "127.0.0.1", unused_tcp_port).start()
        assert await client.complete(messages) == "answer"
        if backend == "deepseek":
            assert "web_search not used" in caplog.text
        else:
            assert "web_search" not in caplog.text
        assert len(captured) == 1
        authorization, payload = captured[0]
        assert isinstance(payload, dict)
        assert payload["messages"] == messages
        if backend == "deepseek":
            assert authorization == "Bearer test-key"
            assert payload["thinking"] == {"type": "disabled"}
            assert payload["tools"] == [{"type": "deepseek_web_search"}]
        else:
            assert authorization is None
            assert payload["extra_body"] == {
                "chat_template_kwargs": {"enable_thinking": False}
            }
            assert "tools" not in payload
        status = 503
        with pytest.raises(RuntimeError, match="503"):
            _ = await client.complete(messages)
    finally:
        await client.close()
        await runner.cleanup()


def test_reply_decodes_text_and_search_count() -> None:
    """A reply exposes its answer text and the count of server tool calls."""
    raw = (
        b'{"choices":[{"message":{"content":"answer","server_tool_calls":['
        b'{"calls":[{"kind":"search"},{"kind":"image_search"},{"kind":"read_link"}]}'
        b"]}}]}"
    )
    reply = decode_reply(raw)
    assert reply.text == "answer"
    assert reply.web_searches == 3
    plain = b'{"choices":[{"message":{"content":"answer"}}]}'
    assert decode_reply(plain).web_searches == 0


async def test_deepseek_logs_used_web_search(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    unused_tcp_port: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A DeepSeek reply with server-side searches logs that web search was used."""

    async def reply(_request: web.Request) -> web.Response:
        return web.json_response(
            {
                "choices": [
                    {
                        "message": {
                            "content": "answer",
                            "server_tool_calls": [{"calls": [{"kind": "search"}]}],
                        }
                    }
                ]
            }
        )

    app = web.Application()
    _ = app.router.add_post("/chat", reply)
    runner = web.AppRunner(app)
    await runner.setup()
    monkeypatch.setattr(
        provider, "DEEPSEEK_URL", f"http://127.0.0.1:{unused_tcp_port}/chat"
    )
    settings = AISettings(
        provider=ProviderConfig(
            name="deepseek", model="model-name", api_key="test-key"
        ),
        prompt_file=tmp_path / "prompt.txt",
        use_context=False,
        context_options=ContextOptions(),
        save_memory=False,
        web_search=True,
    )
    client = ChatClient(settings)
    caplog.set_level(logging.INFO, logger="cogs.fgp_ai.provider")
    try:
        await web.TCPSite(runner, "127.0.0.1", unused_tcp_port).start()
        assert await client.complete([{"role": "user", "content": "hello"}]) == "answer"
    finally:
        await client.close()
        await runner.cleanup()
    assert "web_search used, searches=1" in caplog.text


async def test_history_does_not_include_restricted_server_channels(
    *, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Permissions and age limits are evaluated when assembling the model context."""
    now = datetime.now(UTC)
    allowed = discord.Permissions(view_channel=True, read_message_history=True)
    member = double(discord.Member, display_name="tester")
    guild = double(discord.Guild, id=10, name="test", me=member)
    public = double(
        discord.TextChannel,
        id=11,
        name="public",
        guild=guild,
        overwrites={},
        permissions_for=Mock(return_value=allowed),
        is_nsfw=Mock(return_value=False),
    )
    restricted = double(
        discord.TextChannel,
        id=12,
        name="restricted",
        guild=guild,
        overwrites={},
        permissions_for=Mock(return_value=discord.Permissions(view_channel=True)),
        is_nsfw=Mock(return_value=False),
    )
    adult = double(
        discord.TextChannel,
        id=13,
        name="adult",
        guild=guild,
        overwrites={},
        permissions_for=Mock(return_value=allowed),
        is_nsfw=Mock(return_value=True),
    )
    monkeypatch.setattr(
        guild,
        "get_channel",
        Mock(
            side_effect={
                channel.id: channel for channel in (public, restricted, adult)
            }.get
        ),
    )

    initial = double(
        discord.Message,
        id=1,
        content="previous observation",
        guild=guild,
        author=member,
        channel=public,
        created_at=now - timedelta(minutes=1),
        reference=None,
    )

    async def recent(**_kwargs: object) -> AsyncIterator[discord.Message]:
        yield initial

    destination = double(
        discord.TextChannel,
        id=14,
        name="destination",
        guild=guild,
        history=recent,
        typing=_typing,
        is_nsfw=Mock(return_value=False),
    )
    incoming = double(
        discord.Message,
        id=4,
        guild=guild,
        channel=destination,
        author=member,
        created_at=now,
        reference=None,
    )
    history = GuildHistory()
    history.remember(initial)
    for channel in (restricted, adult):
        history.remember(
            double(
                discord.Message,
                id=channel.id,
                content="sensitive text",
                guild=guild,
                author=member,
                channel=channel,
                created_at=now - timedelta(minutes=1),
            )
        )
    joined = await recent_context(incoming, ContextOptions(guild=True), history)
    assert "previous observation" in joined
    assert "#public" in joined
    assert "sensitive text" not in joined
    history.discard((initial.id,))
    assert not history.for_message(incoming)


def test_long_replies_split_at_sentence_boundaries() -> None:
    """The Discord delivery layer keeps complete sentences when the limit permits."""
    first = "a" * 1150 + "."
    second = "b" * 1150
    chunks = split_for_discord(f"{first} {second}")
    assert chunks == [first, second]
    assert all(len(chunk) <= CHUNK_SOFT_LIMIT for chunk in chunks)


def test_runtime_context_states_time_and_place() -> None:
    """The system prompt receives harness-style time and session reminders."""
    now = datetime(2026, 12, 28, 18, 34, 16, tzinfo=timezone(timedelta(hours=7)))
    clock = RequestClock(zone=timezone(timedelta(hours=7)), label="Asia/Krasnoyarsk")
    message = double(
        discord.Message,
        guild=double(discord.Guild, id=10, name="test"),
        channel=double(discord.TextChannel, id=11, name="general"),
        author=double(discord.User, id=7, display_name="tester"),
        created_at=datetime(2026, 12, 28, 11, 30, 0, tzinfo=UTC),
    )
    text = build_runtime_context(message, clock=clock, now=now)
    assert "<system-reminder>" in text
    assert "Time sampled while preparing this request:" in text
    assert "2026-12-28T18:34:16+07:00[Asia/Krasnoyarsk]" in text
    assert "Request time zone: Asia/Krasnoyarsk" in text
    assert "Current date: 2026-12-28" in text
    assert "Day of week: Monday" in text
    assert "Server: test" in text
    assert "Channel: #general" in text
    assert "Message author: tester" in text
    assert "Message sent: 2026-12-28T18:30:00+07:00[Asia/Krasnoyarsk]" in text
    assert "at most 1-2" in text
    assert "[label](https://example.com)" in text


def test_builtin_web_search_defaults_to_deepseek(
    *, monkeypatch: pytest.MonkeyPatch
) -> None:
    """DeepSeek enables its server-side web search by default; env can turn it off."""
    monkeypatch.setenv("FGP_AI_LLM_PROVIDER", "deepseek")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "test-key")
    monkeypatch.setenv("FGP_AI_PROMPT_FILE", "prompt.txt")
    monkeypatch.delenv("FGP_AI_WEB_SEARCH", raising=False)
    monkeypatch.delenv("FGP_AI_TIMEZONE", raising=False)
    assert AISettings.from_env().web_search
    monkeypatch.setenv("FGP_AI_WEB_SEARCH", "false")
    assert not AISettings.from_env().web_search
    monkeypatch.setenv("FGP_AI_TIMEZONE", "Asia/Krasnoyarsk")
    assert AISettings.from_env().timezone == "Asia/Krasnoyarsk"
    monkeypatch.setenv("FGP_AI_LLM_PROVIDER", "kobold")
    monkeypatch.delenv("FGP_AI_WEB_SEARCH", raising=False)
    assert not AISettings.from_env().web_search
