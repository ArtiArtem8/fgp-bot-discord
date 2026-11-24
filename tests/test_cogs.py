"""Command orchestration and event listeners at controlled Discord boundaries."""

import asyncio
import inspect
import secrets
from typing import TYPE_CHECKING, cast
from unittest.mock import AsyncMock

import aiosqlite
import discord
import pytest

from cogs import api_cog, listener_cog, local_cog, no_prefix_cog
from cogs.api_cog import ApiCog
from cogs.listener_cog import ListenerCog
from cogs.local_cog import LocalCog
from cogs.no_prefix_cog import PrefixBlockerCog
from cogs.views.api_views import TagSearchView
from core.api_client import MediaAPIClient
from core.exceptions import InvalidCategoryError
from core.models import FileRecord
from core.models.enums import Category
from core.repositories import FileRepository
from core.services.file_manager import FileManager
from main import FGPBot
from tests.doubles import InteractionHarness, double

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping


async def invoke(
    command: object, cog: object, interaction: discord.Interaction, **kwargs: object
) -> None:
    """Invoke Discord's unbound cog callback, which its bound annotation omits."""
    attributes = cast("Mapping[str, object]", vars(command))
    callback = attributes["_callback"]
    assert inspect.iscoroutinefunction(callback)
    bound = cast("Callable[..., Awaitable[None]]", callback)
    await bound(cog, interaction, **kwargs)


def local_bot() -> FGPBot:
    """Mock only persistence and network resources for command dispatch tests."""
    manager = double(FileManager, db=double(FileRepository))
    return double(
        FGPBot,
        file_manager=manager,
        owner_id=123,
        emojis=[],
        is_owner=AsyncMock(return_value=True),
    )


@pytest.mark.parametrize(
    ("kind", "identifier"),
    [("meme", ""), ("meme", "hash"), ("private", ""), ("private", "hash")],
)
async def test_local_delivery_dispatch(
    *, kind: str, identifier: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Local commands defer privately and select the intended delivery workflow."""
    cog = LocalCog(local_bot())
    harness = InteractionHarness()
    by_id, random = AsyncMock(), AsyncMock()
    monkeypatch.setattr(cog.delivery, "send_file_by_identifier", by_id)
    monkeypatch.setattr(cog.delivery, "send_random_file", random)
    await invoke(
        cog.meme if kind == "meme" else cog.private,
        cog,
        harness.interaction,
        identifier=identifier,
    )
    harness.defer.assert_awaited_once_with(thinking=True, ephemeral=True)
    assert harness.edit_original.call_args is not None
    search = "Searching for meme..." if kind == "meme" else "Searching for private..."
    assert harness.edit_original.call_args.kwargs["content"] == f"{search} 🙂"
    harness.followup.assert_not_awaited()
    (by_id if identifier else random).assert_awaited_once()


@pytest.mark.parametrize(
    ("kind", "channel"),
    [
        ("meme", None),
        ("private", None),
        ("private", double(discord.Thread)),
        ("private", double(discord.TextChannel, is_nsfw=lambda: False)),
    ],
)
async def test_local_context_guards(
    *, kind: str, channel: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Unsupported contexts receive an immediate private response."""
    cog = LocalCog(local_bot())
    harness = InteractionHarness()
    monkeypatch.setattr(harness.interaction, "channel", channel)
    await invoke(cog.meme if kind == "meme" else cog.private, cog, harness.interaction)
    harness.respond.assert_awaited_once()
    harness.defer.assert_not_awaited()


@pytest.mark.parametrize("duplicate", [True, False])
async def test_add_file_dispatch(
    *, sample_file_record: FileRecord, duplicate: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Duplicates are discarded and new uploads reach the add workflow."""
    bot = local_bot()
    cog = LocalCog(bot)
    harness = InteractionHarness()
    monkeypatch.setattr(
        bot.file_manager, "download_file", AsyncMock(return_value=sample_file_record)
    )
    monkeypatch.setattr(
        bot.file_manager,
        "get_file_record_by_hash",
        AsyncMock(return_value=sample_file_record if duplicate else None),
    )
    discard = AsyncMock()
    monkeypatch.setattr(bot.file_manager, "discard_pending_file", discard)
    add = AsyncMock()
    monkeypatch.setattr(cog.delivery, "add_file_flow", add)
    await invoke(
        cog.add_file,
        cog,
        harness.interaction,
        file=double(discord.Attachment, filename="image.png"),
        category="meme",
    )
    discard.assert_awaited_once()
    if duplicate:
        harness.followup.assert_not_awaited()
        harness.channel_send.assert_not_awaited()
        assert harness.edit_original.call_args is not None
        assert "File already exists in database!" in str(
            harness.edit_original.call_args.kwargs["content"]
        )
        add.assert_not_awaited()
    else:
        add.assert_awaited_once()


@pytest.mark.parametrize(
    "error", [InvalidCategoryError("category"), OSError("download")]
)
async def test_add_file_errors(
    *, error: Exception, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Download failures produce a status response instead of a leaked exception."""
    bot = local_bot()
    cog = LocalCog(bot)
    harness = InteractionHarness()
    monkeypatch.setattr(bot.file_manager, "download_file", AsyncMock(side_effect=error))
    await invoke(
        cog.add_file,
        cog,
        harness.interaction,
        file=double(discord.Attachment),
        category="meme",
    )
    assert harness.edit_original.call_args is not None
    assert harness.edit_original.call_args.kwargs["content"] != "Downloading file..."
    harness.followup.assert_not_awaited()
    harness.channel_send.assert_not_awaited()


async def test_cancelled_upload_discards_only_pending_files(
    *, sample_file_record: FileRecord, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancellation during confirmation or conversion returns files to their owner."""
    bot = local_bot()
    cog = LocalCog(bot)
    harness = InteractionHarness()
    monkeypatch.setattr(
        bot.file_manager, "download_file", AsyncMock(return_value=sample_file_record)
    )
    monkeypatch.setattr(
        bot.file_manager, "get_file_record_by_hash", AsyncMock(return_value=None)
    )
    monkeypatch.setattr(
        cog.delivery, "add_file_flow", AsyncMock(side_effect=asyncio.CancelledError)
    )
    discard = AsyncMock()
    monkeypatch.setattr(bot.file_manager, "discard_pending_file", discard)
    with pytest.raises(asyncio.CancelledError):
        await invoke(
            cog.add_file,
            cog,
            harness.interaction,
            file=double(discord.Attachment),
            category="meme",
        )
    discard.assert_awaited_once_with(sample_file_record)


@pytest.mark.parametrize("command", ["add", "remove"])
async def test_owner_guards(*, command: str) -> None:
    """Unauthorized callers cannot start owner-only file operations."""
    bot = local_bot()
    bot.owner_id = 999
    cog = LocalCog(bot)
    harness = InteractionHarness()
    if command == "add":
        await invoke(
            cog.add_file,
            cog,
            harness.interaction,
            file=double(discord.Attachment),
            category="meme",
        )
    else:
        await invoke(cog.remove_file, cog, harness.interaction, file_hash="hash")
    harness.respond.assert_awaited_once()
    harness.defer.assert_not_awaited()


@pytest.mark.parametrize("present", [True, False])
@pytest.mark.parametrize("delete_disk", [True, False])
async def test_remove_file(
    *,
    sample_file_record: FileRecord,
    present: bool,
    delete_disk: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Removal changes storage only when the hash resolves to a record."""
    bot = local_bot()
    cog = LocalCog(bot)
    harness = InteractionHarness()
    monkeypatch.setattr(
        bot.file_manager,
        "get_file_record_by_hash",
        AsyncMock(return_value=sample_file_record if present else None),
    )
    remove = AsyncMock(return_value=True)
    monkeypatch.setattr(bot.file_manager, "delete_file_metadata", remove)
    remove_disk = AsyncMock()
    monkeypatch.setattr(bot.file_manager, "delete_file_record", remove_disk)
    await invoke(
        cog.remove_file,
        cog,
        harness.interaction,
        file_hash="hash",
        delete_from_disk=delete_disk,
    )
    if present and delete_disk:
        remove_disk.assert_awaited_once_with(sample_file_record)
        remove.assert_not_awaited()
    elif present:
        remove.assert_awaited_once_with(sample_file_record)
        remove_disk.assert_not_awaited()
    else:
        remove.assert_not_awaited()
        remove_disk.assert_not_awaited()


@pytest.mark.parametrize("count", [0, 1, 2])
async def test_file_info(
    *, sample_file_record: FileRecord, count: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Information lookup handles absent, single and paginated matches."""
    cog = LocalCog(local_bot())
    harness = InteractionHarness()
    monkeypatch.setattr(
        cog.bot.file_manager,
        "find_files",
        AsyncMock(return_value=[sample_file_record] * count),
    )
    await invoke(cog.info, cog, harness.interaction, identifier="hash")
    harness.defer.assert_awaited_once()
    assert harness.edit_original.call_args is not None
    fields = harness.edit_original.call_args.kwargs
    if count:
        assert fields["content"] is None
        embed = fields["embed"]
        assert isinstance(embed, discord.Embed)
        assert sum(field.name == " " for field in embed.fields) == 1
    else:
        assert "not found" in str(fields["content"])


async def test_update_and_owner_check(*, monkeypatch: pytest.MonkeyPatch) -> None:
    """Owner checks use the bot's policy, and update triggers a scan."""
    bot = local_bot()
    cog = LocalCog(bot)
    harness = InteractionHarness()
    monkeypatch.setattr(harness.interaction, "client", bot)
    check = cog.update.checks[0](harness.interaction)
    assert await check if inspect.isawaitable(check) else check
    scan = AsyncMock()
    monkeypatch.setattr(bot.file_manager, "load_all_files", scan)
    await invoke(cog.update, cog, harness.interaction)
    scan.assert_awaited_once()
    monkeypatch.setattr(harness.interaction, "client", double(discord.Client))
    check = cog.update.checks[0](harness.interaction)
    assert not (await check if inspect.isawaitable(check) else check)


async def test_tag_command(*, monkeypatch: pytest.MonkeyPatch) -> None:
    """Tag command initializes the interactive search view."""
    bot = double(FGPBot, emojis=[], api_client=double(MediaAPIClient))
    cog = ApiCog(bot)
    harness = InteractionHarness()
    update = AsyncMock()
    monkeypatch.setattr(TagSearchView, "update_display", update)
    await invoke(
        cog.tags, cog, harness.interaction, search="cat", category=Category.GENERAL
    )
    update.assert_awaited_once()


@pytest.mark.parametrize("own_message", [True, False])
async def test_listener_reactions(
    *, own_message: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only messages from other users receive an eligible random reaction."""
    bot = local_bot()
    user = double(discord.ClientUser, id=1)
    monkeypatch.setattr(bot, "user", user)
    react = AsyncMock()
    message = double(
        discord.Message,
        author=user if own_message else double(discord.User),
        guild=None,
        add_reaction=react,
        jump_url="https://example.invalid",
    )

    def lucky(_limit: int) -> int:
        return 0

    monkeypatch.setattr(secrets, "randbelow", lucky)
    cog = ListenerCog(bot)
    await cog.on_ready()
    await cog.on_message(message)
    if own_message:
        react.assert_not_awaited()
    else:
        react.assert_awaited_once_with("👍")
    monkeypatch.setattr(bot, "user", None)
    await cog.on_ready()


@pytest.mark.parametrize(
    ("content", "is_bot", "replies"),
    [("!fgp m", False, True), ("plain", False, False), ("!fgp m", True, False)],
)
async def test_prefix_suggestions(
    *, content: str, is_bot: bool, replies: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Prefix detection leaves unrelated messages alone and suggests slash commands."""
    bot = local_bot()
    bot.get_prefix = AsyncMock(return_value="!fgp")
    monkeypatch.setattr(bot.tree, "get_commands", lambda: [LocalCog.meme])
    reply = AsyncMock()
    message = double(
        discord.Message,
        content=content,
        author=double(discord.User, bot=is_bot),
        reply=reply,
    )
    await PrefixBlockerCog(bot).on_message(message)
    if replies:
        reply.assert_awaited_once()
    else:
        reply.assert_not_awaited()


async def test_extension_registration() -> None:
    """All committed extensions register successfully on a real bot."""
    bot = FGPBot()
    try:
        await api_cog.setup(bot)
        await local_cog.setup(bot)
        await listener_cog.setup(bot)
        await no_prefix_cog.setup(bot)
        assert len(bot.cogs) == 4
    finally:
        await bot.close()


async def test_prefix_does_not_suggest_message_menu() -> None:
    """A message command never becomes a slash-command suggestion."""
    bot = FGPBot()
    bot.get_prefix = AsyncMock(return_value="!fgp")
    async with bot:
        await ApiCog(bot).cog_load()
        reply = AsyncMock()
        message = double(
            discord.Message,
            content="!fgp Post Info",
            author=double(discord.User, bot=False),
            reply=reply,
        )
        await PrefixBlockerCog(bot).on_message(message)
        reply.assert_awaited_once_with(
            "Префиксы убраны; воспользуйтесь слэш-командами.",
            mention_author=False,
            delete_after=30,
        )


@pytest.mark.parametrize(
    ("query", "available", "expected"),
    [
        ("m", True, "m"),
        ("M!!!", True, "m"),
        ("TAGS", True, "t"),
        ("tgas", True, "t"),
        ("", True, None),
        ("!!!", True, None),
        ("zzzz", True, None),
        ("m", False, None),
    ],
)
async def test_prefix_suggestion_matching(
    *,
    query: str,
    available: bool,
    expected: str | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Suggestions normalize input, tolerate typos and reject empty or weak matches."""
    bot = local_bot()
    bot.get_prefix = AsyncMock(return_value="!fgp")
    monkeypatch.setattr(
        bot.tree,
        "get_commands",
        lambda: [LocalCog.meme, ApiCog.tags] if available else [],
    )
    reply = AsyncMock()
    message = double(
        discord.Message,
        content=f"!fgp {query}",
        author=double(discord.User, bot=False),
        reply=reply,
    )
    await PrefixBlockerCog(bot).on_message(message)
    response = "Префиксы убраны; воспользуйтесь слэш-командами."
    if expected is not None:
        response += f" (возможно вы имели в виду `/{expected}`)"
    reply.assert_awaited_once_with(response, mention_author=False, delete_after=30)


@pytest.mark.parametrize("database_error", [False, True])
async def test_remove_does_not_report_false_success(
    *,
    sample_file_record: FileRecord,
    monkeypatch: pytest.MonkeyPatch,
    database_error: bool,
) -> None:
    """Concurrent removal and database failure have distinct, truthful responses."""
    bot = local_bot()
    cog = LocalCog(bot)
    harness = InteractionHarness()
    monkeypatch.setattr(
        bot.file_manager,
        "get_file_record_by_hash",
        AsyncMock(return_value=sample_file_record),
    )
    remove = AsyncMock(
        return_value=False,
        side_effect=aiosqlite.OperationalError("blocked") if database_error else None,
    )
    monkeypatch.setattr(bot.file_manager, "delete_file_metadata", remove)
    await invoke(cog.remove_file, cog, harness.interaction, file_hash="hash")
    response = str(harness.edit_original.call_args)
    assert (
        "Failed to remove file" if database_error else "already removed"
    ) in response
    assert "Removed file record" not in response


@pytest.mark.parametrize("stage", ["lookup", "result"])
async def test_remove_survives_failed_progress_or_result_edit(
    *, sample_file_record: FileRecord, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    """An optional panel failure never stops removal or turns success into failure."""
    bot = local_bot()
    cog = LocalCog(bot)
    harness = InteractionHarness()
    monkeypatch.setattr(
        bot.file_manager,
        "get_file_record_by_hash",
        AsyncMock(return_value=sample_file_record),
    )
    remove = AsyncMock(return_value=True)
    monkeypatch.setattr(bot.file_manager, "delete_file_metadata", remove)
    updates: list[str] = []

    async def edit(**fields: object) -> None:
        content = str(fields["content"])
        updates.append(content)
        prefix = "Looking up" if stage == "lookup" else "Removed file record"
        if content.startswith(prefix):
            raise TimeoutError

    harness.edit_original.side_effect = edit
    await invoke(cog.remove_file, cog, harness.interaction, file_hash="hash")
    remove.assert_awaited_once_with(sample_file_record)
    assert updates[-1].startswith("Removed file record")
    harness.followup.assert_not_awaited()
    harness.channel_send.assert_not_awaited()
