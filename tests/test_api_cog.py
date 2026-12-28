"""Exercise API delivery in the original private panel and the public channel."""

import asyncio
import secrets
from dataclasses import replace
from datetime import timedelta
from hashlib import sha256
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import aiohttp
import discord
import pytest
from aiolimiter import AsyncLimiter

from cogs.api_cog import ApiCog
from cogs.views.decision import DecisionView
from core.api_client import APIConfig, ContentParams, MediaAPIClient
from core.api_compressor import ApiCompressor, PreparedAttachment
from core.discord_interaction_utils import (
    edit_private_response,
    nsfw_context_error,
    report_command_error,
)
from core.exceptions import APIError, FileTooLargeError, MediaError, MediaFailure
from core.models import MediaContent, MediaFile
from core.models.enums import DateRange, FileType, MediaChoice, Rating, SortOrder
from core.models.media_content import PostDetails
from core.services import recent_media
from core.services.recent_media import RecentMedia
from main import FGPBot
from tests.doubles import InteractionHarness, double
from tests.test_cogs import invoke
from utils.media.errors import PreparationError, PreparationFailure


def post(number: int) -> MediaContent:
    """Build a distinct post with a private download URL."""
    return MediaContent(
        content_id=number,
        file=MediaFile(
            12,
            f"{number:032x}",
            f"https://cdn.invalid/{number}?secret=synthetic",
            "png",
        ),
        rating="s",
    )


@pytest.fixture(name="api_cog")
def api_fixture(*, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ApiCog:
    """Mock the API boundary and isolate staged source files."""

    def canonical(number: int) -> str:
        return f"https://posts.invalid/posts/{number}"

    client = double(
        MediaAPIClient,
        get_content=AsyncMock(return_value=[post(1)]),
        download_file=AsyncMock(return_value=b"downloaded"),
        canonical_post_url=canonical,
    )
    bot = double(
        FGPBot,
        api_client=client,
        emojis=[],
        tree=FGPBot().tree,
        user=double(discord.ClientUser, id=999),
    )
    cog = ApiCog(bot)
    monkeypatch.setattr(cog, "_compressor", ApiCompressor(tmp_path))
    return cog


def not_found() -> discord.NotFound:
    """Represent an unavailable Discord interaction or channel."""
    return discord.NotFound(
        double(aiohttp.ClientResponse, status=404, reason="Not Found"),
        {"code": 10062, "message": "Unknown interaction"},
    )


def panel_text(harness: InteractionHarness) -> str:
    """Read the terminal edit to the original private response."""
    assert harness.edit_original.call_args is not None
    return str(harness.edit_original.call_args.kwargs["content"])


@pytest.mark.parametrize("download", [False, True])
async def test_transport_reset_is_reported_as_network_failure(
    *,
    api_cog: ApiCog,
    download: bool,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Drive /e through the real HTTP worker with a raw socket reset."""
    api = MediaAPIClient(
        APIConfig("name", "key", "tests", "https://api.example.invalid")
    )
    api.limiter = AsyncLimiter(1_000, 1)
    monkeypatch.setattr(api_cog.bot, "api_client", api)
    monkeypatch.setattr(
        api.session,
        "get",
        Mock(side_effect=ConnectionResetError("synthetic-private-url")),
    )
    harness = InteractionHarness()
    try:
        if download:
            monkeypatch.setattr(api, "get_content", AsyncMock(return_value=[post(1)]))
        await invoke(api_cog.posts, api_cog, harness.interaction)
    finally:
        await api.close()
    harness.channel_send.assert_not_awaited()
    expected = (
        "The media download failed."
        if download
        else "Connection Error, try again later"
    )
    assert expected in panel_text(harness)
    operation = "Media download" if download else "Media post search"
    assert f"{operation} failed (ClientConnectionError" in caplog.text
    assert "caused by ConnectionResetError" in caplog.text
    assert "synthetic-private-url" not in caplog.text


@pytest.mark.parametrize("has_posts", [False, True])
async def test_deferred_visibility_contract(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch, has_posts: bool
) -> None:
    """Resolve the deferred ephemeral response before attempting a separate upload."""
    harness = InteractionHarness()

    async def search(*, content_params: ContentParams) -> list[MediaContent]:
        assert content_params.tags == ["private_tag"]
        harness.defer.assert_awaited_once_with(thinking=True, ephemeral=True)
        assert panel_text(harness) == "Searching for posts... 🙂"
        return [post(1)] if has_posts else []

    monkeypatch.setattr(api_cog.bot.api_client, "get_content", search)
    encode = AsyncMock()
    monkeypatch.setattr(ApiCompressor, "prepare_file", encode)
    await invoke(api_cog.posts, api_cog, harness.interaction, tags="private_tag")
    encode.assert_not_awaited()
    harness.followup.assert_not_awaited()
    if not has_posts:
        assert panel_text(harness) == "No downloadable posts found 🙂"
        harness.channel_send.assert_not_awaited()
        return

    harness.channel_send.assert_awaited_once()
    assert harness.channel_send.call_args is not None
    kwargs = harness.channel_send.call_args.kwargs
    file = kwargs["file"]
    assert isinstance(file, discord.File)
    assert file.filename == f"{sha256(b'downloaded').hexdigest()}.png"
    assert set(kwargs) == {"file", "nonce", "allowed_mentions"}
    mentions = kwargs["allowed_mentions"]
    assert isinstance(mentions, discord.AllowedMentions)
    assert mentions.to_dict() == {"parse": []}
    assert panel_text(harness).splitlines() == [
        "Media sent successfully. 🙂",
        "-# [Original post](<https://posts.invalid/posts/1>)",
    ]
    assert "synthetic" not in panel_text(harness)


async def test_unacknowledged_interaction_never_sends_media(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An expired initial acknowledgement cannot authorize a channel upload."""
    harness = InteractionHarness()
    harness.defer.side_effect = not_found()
    search = AsyncMock(return_value=[post(1)])
    monkeypatch.setattr(api_cog.bot.api_client, "get_content", search)
    await invoke(api_cog.posts, api_cog, harness.interaction)
    harness.followup.assert_not_awaited()
    harness.channel_send.assert_not_awaited()
    search.assert_not_awaited()
    next_request = InteractionHarness()
    await invoke(api_cog.posts, api_cog, next_request.interaction)
    next_request.channel_send.assert_awaited_once()


async def test_pending_download_warns_in_the_private_status(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An in-progress download shows the brief notice without a separate message."""
    harness = InteractionHarness()
    interaction = harness.interaction
    monkeypatch.setattr(
        interaction, "expires_at", discord.utils.utcnow() + timedelta(seconds=10)
    )
    notice_seen = asyncio.Event()

    async def see_status(**fields: object) -> None:
        if (
            fields.get("content")
            == "The private status expires soon. Preparing the file."
        ):
            notice_seen.set()

    async def download(_url: str) -> bytes:
        _ = await notice_seen.wait()
        harness.channel_send.assert_not_awaited()
        return b"downloaded"

    harness.edit_original.side_effect = see_status
    monkeypatch.setattr(api_cog.bot.api_client, "download_file", download)
    async with asyncio.timeout(2):
        await invoke(api_cog.posts, api_cog, interaction)

    harness.followup.assert_not_awaited()
    harness.respond.assert_not_awaited()
    harness.channel_send.assert_awaited_once()
    assert "Media sent successfully" in panel_text(harness)


@pytest.mark.parametrize("destination", ["allowed", "sfw", "forbidden", "different"])
async def test_late_compression_upload_checks_original_channel(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch, destination: str
) -> None:
    """Only a valid original destination can receive the finished attachment."""
    harness = InteractionHarness()
    interaction = harness.interaction
    interaction.filesize_limit = 5
    monkeypatch.setattr(
        interaction,
        "guild",
        double(discord.Guild, me=double(discord.Member), filesize_limit=5),
    )
    late_send = AsyncMock(return_value=double(discord.Message, id=900))
    permissions = (
        discord.Permissions.all()
        if destination != "forbidden"
        else discord.Permissions.none()
    )

    def permissions_for(_member: discord.Member) -> discord.Permissions:
        return permissions

    fresh_channel = double(
        discord.TextChannel,
        id=456 if destination != "different" else 999,
        is_nsfw=lambda: destination != "sfw",
        permissions_for=permissions_for,
        send=late_send,
    )
    fetch = AsyncMock(return_value=fresh_channel)
    monkeypatch.setattr(
        interaction, "client", double(discord.Client, fetch_channel=fetch)
    )

    async def finish_encoding(*_args: object, **_kwargs: object) -> PreparedAttachment:
        monkeypatch.setattr(interaction, "is_expired", lambda: True)
        return PreparedAttachment(b"fit", ".png", original_size=10)

    monkeypatch.setattr(ApiCompressor, "prepare_file", finish_encoding)
    await invoke(api_cog.posts, api_cog, interaction)

    fetch.assert_awaited_once_with(456)
    harness.channel_send.assert_not_awaited()
    harness.followup.assert_not_awaited()
    harness.respond.assert_not_awaited()
    if destination == "allowed":
        late_send.assert_awaited_once()
        assert late_send.call_args is not None
        assert set(late_send.call_args.kwargs) == {"file", "allowed_mentions", "nonce"}
    else:
        late_send.assert_not_awaited()


async def test_unpublished_decision_never_starts_alternate_delivery(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed panel with required buttons cannot stand in for a user's choice."""
    harness = InteractionHarness()
    harness.edit_original.side_effect = TimeoutError()
    search = AsyncMock(return_value=[post(1), post(2)])
    download = AsyncMock(side_effect=MediaError(MediaFailure.DOWNLOAD_LIMIT_EXCEEDED))
    monkeypatch.setattr(api_cog.bot.api_client, "get_content", search)
    monkeypatch.setattr(api_cog.bot.api_client, "download_file", download)
    await invoke(api_cog.posts, api_cog, harness.interaction)
    download.assert_awaited_once()
    harness.channel_send.assert_not_awaited()
    harness.followup.assert_not_awaited()


@pytest.mark.parametrize(
    "error", [APIError("synthetic_key"), RuntimeError("synthetic_key")]
)
async def test_request_errors_stay_private_when_token_expires(
    *,
    api_cog: ApiCog,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    error: Exception,
) -> None:
    """Service and global command errors never cause a public fallback."""
    harness = InteractionHarness()
    harness.edit_original.side_effect = [None, not_found()]
    harness.done.return_value = True
    monkeypatch.setattr(
        api_cog.bot.api_client, "get_content", AsyncMock(side_effect=error)
    )
    if isinstance(error, APIError):
        await invoke(api_cog.posts, api_cog, harness.interaction)
    else:
        with pytest.raises(RuntimeError, match="synthetic_key"):
            await invoke(api_cog.posts, api_cog, harness.interaction)
        await report_command_error(
            harness.interaction,
            discord.app_commands.CommandInvokeError(api_cog.posts, error),
        )
    harness.channel_send.assert_not_awaited()
    harness.followup.assert_not_awaited()
    assert "synthetic_key" not in caplog.text


async def test_duplicate_request_and_shutdown(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject a second request from an active user and drain on unload."""
    entered, release = asyncio.Event(), asyncio.Event()

    async def search(**_kwargs: object) -> list[MediaContent]:
        entered.set()
        _ = await release.wait()
        return []

    monkeypatch.setattr(api_cog.bot.api_client, "get_content", search)
    first, second = InteractionHarness(), InteractionHarness()
    async with asyncio.timeout(3):
        task = asyncio.create_task(invoke(api_cog.posts, api_cog, first.interaction))
        _ = await entered.wait()
        await invoke(api_cog.posts, api_cog, second.interaction)
        second.respond.assert_awaited_once()
        assert second.respond.call_args is not None
        assert second.respond.call_args.kwargs["ephemeral"] is True
        await api_cog.cog_unload()
        assert task.cancelled()
        release.set()
        await invoke(api_cog.posts, api_cog, InteractionHarness().interaction)


@pytest.mark.parametrize(
    "channel",
    [None, double(discord.TextChannel, is_nsfw=lambda: False), double(discord.Thread)],
)
async def test_context_rejected_before_network(
    *, api_cog: ApiCog, channel: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Unsupported or non-NSFW channels are rejected before defer."""
    harness = InteractionHarness()
    monkeypatch.setattr(harness.interaction, "channel", channel)
    await invoke(api_cog.posts, api_cog, harness.interaction)
    harness.respond.assert_awaited_once()
    harness.defer.assert_not_awaited()


@pytest.mark.parametrize("parent_age_flag", [None, False, True])
def test_thread_context_uses_discord_parent_policy(
    *, parent_age_flag: bool | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Threads are age-restricted only when their known parent is restricted."""
    parent = (
        None
        if parent_age_flag is None
        else double(discord.ForumChannel, is_nsfw=lambda: parent_age_flag)
    )
    thread = double(discord.Thread, parent=parent)
    monkeypatch.setattr(thread, "is_nsfw", lambda: discord.Thread.is_nsfw(thread))
    interaction = InteractionHarness().interaction
    monkeypatch.setattr(interaction, "channel", thread)
    assert (nsfw_context_error(interaction) is None) == (parent_age_flag is True)


async def test_direct_message_uses_discord_opt_in_and_bot_channel(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The SDK delivers the registered command in the bot's DM context."""
    harness = InteractionHarness()
    monkeypatch.setattr(harness.interaction, "guild_id", None)
    monkeypatch.setattr(harness.interaction, "is_guild_integration", lambda: False)
    channel = double(discord.DMChannel, id=456, send=harness.channel_send)
    monkeypatch.setattr(harness.interaction, "channel", channel)
    await invoke(api_cog.posts, api_cog, harness.interaction)
    harness.channel_send.assert_awaited_once()
    group = double(discord.Interaction, channel=double(discord.GroupChannel))
    assert nsfw_context_error(group) is not None


@pytest.mark.parametrize("condition", ["age flag", "attach files", "installation"])
async def test_post_delivery_rechecks_access_after_download(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch, condition: str
) -> None:
    """A ready attachment stays unpublished when the destination is ineligible."""
    harness = InteractionHarness()

    async def download(_url: str) -> bytes:
        if condition == "age flag":
            monkeypatch.setattr(
                harness.interaction,
                "channel",
                double(discord.TextChannel, is_nsfw=lambda: False),
            )
        elif condition == "attach files":
            monkeypatch.setattr(
                harness.interaction,
                "app_permissions",
                discord.Permissions(view_channel=True, send_messages=True),
            )
        else:
            monkeypatch.setattr(
                harness.interaction, "is_guild_integration", lambda: False
            )
        return b"synthetic image"

    monkeypatch.setattr(api_cog.bot.api_client, "download_file", download)
    await invoke(api_cog.posts, api_cog, harness.interaction)
    harness.channel_send.assert_not_awaited()
    assert "cannot send media" in panel_text(harness)


@pytest.mark.parametrize("failure", [TimeoutError(), OSError(), "forbidden"])
async def test_optional_status_failure_does_not_block_a_ready_post(
    *, api_cog: ApiCog, failure: Exception | str
) -> None:
    """Temporary and forbidden status failures leave delivery available."""
    harness = InteractionHarness()
    if failure == "forbidden":
        failure = discord.Forbidden(
            double(aiohttp.ClientResponse, status=403, reason="Forbidden"), "secret"
        )
    assert isinstance(failure, Exception)
    harness.edit_original.side_effect = failure
    with pytest.raises(MediaError) as error:
        await edit_private_response(harness.interaction, content="status")
    expected = (
        MediaFailure.STATUS_FORBIDDEN
        if isinstance(failure, discord.Forbidden)
        else MediaFailure.STATUS_UNAVAILABLE
    )
    assert error.value.reason == expected
    await invoke(api_cog.posts, api_cog, harness.interaction)
    harness.channel_send.assert_awaited_once()
    harness.followup.assert_not_awaited()


async def test_cancellation_during_upload_blocks_repeat_until_expiry(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancellation during upload leaves no receipt and briefly blocks repeats."""
    harness = InteractionHarness()
    started, release = asyncio.Event(), asyncio.Event()
    now = 500.0

    async def send(**_kwargs: object) -> None:
        started.set()
        _ = await release.wait()

    # Replace only the history clock, preserving asyncio's own event-loop clock.
    monkeypatch.setattr(recent_media, "monotonic", lambda: now)
    harness.channel_send.side_effect = send
    async with asyncio.timeout(3):
        task = asyncio.create_task(invoke(api_cog.posts, api_cog, harness.interaction))
        _ = await started.wait()
        _ = task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    retry = InteractionHarness()
    await invoke(api_cog.posts, api_cog, retry.interaction)
    retry.channel_send.assert_not_awaited()
    assert "did not confirm delivery" in panel_text(retry)
    viewer = InteractionHarness()
    receipt = double(
        discord.Message,
        id=789,
        author=api_cog.bot.user,
        channel=viewer.interaction.channel,
    )
    await api_cog.post_info(viewer.interaction, receipt)
    viewer.respond.assert_awaited_once()
    viewer.defer.assert_not_awaited()
    now += 121
    await invoke(api_cog.posts, api_cog, retry.interaction)
    retry.channel_send.assert_awaited_once()


@pytest.mark.parametrize("case", ["known", "unknown", "other bot", "no history access"])
async def test_post_info_uses_only_confirmed_message_id(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """Another viewer can inspect a confirmed receipt; a lookalike has no provenance."""
    original = InteractionHarness()
    original.edit_original.side_effect = [None, None, None, not_found()]
    await invoke(api_cog.posts, api_cog, original.interaction)
    original.channel_send.assert_awaited_once()
    viewer = InteractionHarness()
    monkeypatch.setattr(viewer.interaction, "user", double(discord.User, id=701))
    if case == "no history access":
        monkeypatch.setattr(
            viewer.interaction, "permissions", discord.Permissions(view_channel=True)
        )
    author = (
        double(discord.User, id=707, bot=True)
        if case == "other bot"
        else api_cog.bot.user
    )
    message = double(
        discord.Message,
        id=788 if case == "unknown" else 789,
        author=author,
        channel=viewer.interaction.channel,
        content="https://example.invalid/posts/1",
    )
    details = PostDetails.model_validate(
        {
            "id": 1,
            "rating": "s",
            "files": {"meta": {"duration": 3.95}},
            "uploader_name": "neutral_uploader",
            "stats": {"score": {"up": 0, "down": -2, "total": -2}, "fav_count": 0},
            "tags": {
                "artist": ["@everyone https://evil.invalid `<script>`"]
                + ["𐐀" * 200] * 399,
                "character": ["character_name_(series)"],
                "copyright": ["sample_series"],
                "species": ["sample_species", "mr._wolf", "a+b"],
                "general": ["𐐀" * 200] * 25,
            },
            "sources": [
                "https://art.example.invalid/post?token=synthetic-secret",
                "https://media.example.invalid/",
                "https://gallery.example.invalid/",
                "https://omitted.example.invalid/",
            ],
        }
    )
    lookup = AsyncMock(return_value=details)
    monkeypatch.setattr(api_cog.bot.api_client, "get_post_details", lookup)
    await api_cog.post_info(viewer.interaction, message)
    viewer.channel_send.assert_not_awaited()
    if case != "known":
        lookup.assert_not_awaited()
        viewer.respond.assert_awaited_once()
        assert viewer.respond.call_args is not None
        assert viewer.respond.call_args.kwargs["ephemeral"] is True
        return
    lookup.assert_awaited_once_with(1)
    viewer.defer.assert_awaited_once_with(ephemeral=True, thinking=True)
    assert viewer.edit_original.call_args is not None
    embed = viewer.edit_original.call_args.kwargs["embed"]
    assert isinstance(embed, discord.Embed)
    assert embed.url == "https://posts.invalid/posts/1"
    assert len(embed) < 6000
    assert len(embed.fields) <= 25
    fields = {field.name: field.value for field in embed.fields}
    for value in fields.values():
        assert value is not None
        assert len(value.encode("utf-16-le")) // 2 <= 1024
    assert fields["Score"] == "-2"
    assert fields["Favorites"] == "0"
    assert fields["Comments"] == "Unavailable"
    assert fields["Uploaded by"] == "`neutral_uploader`"
    assert fields["Duration"] == "3.95 s"
    assert fields["Votes"] == "↑ 0 · ↓ 2"
    assert fields["Characters"] == "`character_name_(series)`"
    assert fields["Series"] == "`sample_series`"
    assert fields["Species"] == "`sample_species`, `mr._wolf`, `a+b`"
    assert fields["Source sites"] == (
        "`art.example.invalid`, `media.example.invalid`, `gallery.example.invalid`, …"
    )
    tags = fields["General tags"]
    assert tags is not None
    assert tags.endswith("…")
    artists = fields["Artists"] or ""
    assert artists.endswith("…")
    assert "@everyone" not in artists
    assert "https://" not in artists
    assert embed.image.url is None


async def test_post_info_reports_removed_post_privately(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A missing post finishes the deferred response without publishing anything."""
    harness = InteractionHarness()
    await invoke(api_cog.posts, api_cog, InteractionHarness().interaction)
    message = double(
        discord.Message,
        id=789,
        author=api_cog.bot.user,
        channel=harness.interaction.channel,
    )
    lookup = AsyncMock(return_value=None)
    monkeypatch.setattr(api_cog.bot.api_client, "get_post_details", lookup)
    await api_cog.post_info(harness.interaction, message)
    lookup.assert_awaited_once_with(1)
    assert "source post is unavailable" in panel_text(harness)
    harness.channel_send.assert_not_awaited()


@pytest.mark.parametrize("failure", [None, not_found(), TimeoutError()])
async def test_delivery_history_tracks_confirmation_before_status(
    *, api_cog: ApiCog, failure: Exception | None
) -> None:
    """Refusals stay eligible; uncertain and confirmed uploads block a repeat."""
    first, second = InteractionHarness(), InteractionHarness()

    async def upload(**_kwargs: object) -> discord.Message:
        if failure is not None:
            raise failure
        first.edit_original.side_effect = not_found()
        return double(discord.Message, id=321)

    first.channel_send.side_effect = upload
    await invoke(api_cog.posts, api_cog, first.interaction)
    first.channel_send.assert_awaited_once()
    first.followup.assert_not_awaited()
    if isinstance(failure, TimeoutError):
        assert "did not confirm delivery" in panel_text(first)
    await invoke(api_cog.posts, api_cog, second.interaction)
    if failure is None:
        second.channel_send.assert_not_awaited()
        assert "already sent" in panel_text(second)
    elif isinstance(failure, TimeoutError):
        second.channel_send.assert_not_awaited()
        assert "did not confirm delivery" in panel_text(second)
    else:
        second.channel_send.assert_awaited_once()


async def test_channel_and_user_can_continue_during_decision(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A waiting request owns only its candidate and releases it on Cancel."""
    search = AsyncMock(return_value=[post(1), post(2)])
    monkeypatch.setattr(api_cog.bot.api_client, "get_content", search)
    monkeypatch.setattr(secrets, "choice", min)
    monkeypatch.setattr(
        ApiCompressor,
        "prepare_file",
        AsyncMock(side_effect=FileTooLargeError(6, 4, original_size=10)),
    )
    first, second = InteractionHarness(), InteractionHarness()
    first.interaction.filesize_limit = 4
    second.interaction.user = double(discord.User, id=777)
    pending: asyncio.Queue[DecisionView] = asyncio.Queue()

    async def capture(**kwargs: object) -> None:
        view = kwargs["view"]
        if isinstance(view, DecisionView):
            pending.put_nowait(view)

    first.edit_original.side_effect = capture
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        _ = tasks.create_task(invoke(api_cog.posts, api_cog, first.interaction))
        view = await pending.get()
        await invoke(api_cog.posts, api_cog, second.interaction)
        second.channel_send.assert_awaited_once()
        assert "posts/2" in panel_text(second)
        await view.complete(first.interaction, MediaChoice.CANCEL)
    assert "cancelled" in panel_text(first)
    first.channel_send.assert_not_awaited()
    assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))
    next_request = InteractionHarness()
    await invoke(api_cog.posts, api_cog, next_request.interaction)
    assert "posts/1" in panel_text(next_request)


async def test_another_result_reuses_filters_and_links_actual_post(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retry from the original result list and link only the delivered candidate."""
    search = AsyncMock(return_value=[post(1), post(2)])
    monkeypatch.setattr(api_cog.bot.api_client, "get_content", search)
    monkeypatch.setattr(secrets, "choice", min)
    download = AsyncMock(side_effect=[b"oversize", b"ok"])
    monkeypatch.setattr(api_cog.bot.api_client, "download_file", download)
    monkeypatch.setattr(
        ApiCompressor,
        "prepare_file",
        AsyncMock(side_effect=FileTooLargeError(6, 4, original_size=8)),
    )
    harness = InteractionHarness()
    harness.interaction.filesize_limit = 4

    async def choose(**kwargs: object) -> None:
        view = kwargs["view"]
        if isinstance(view, DecisionView):
            await view.children[0].callback(harness.interaction)

    harness.edit_original.side_effect = choose
    filters = ContentParams(
        tags=["tag"],
        rating=Rating.SAFE,
        file_type=FileType.PNG,
        sort_order=SortOrder.ID_DESC,
        date_range=DateRange.DAY,
        max_filesize_mb=12,
    )
    await invoke(
        api_cog.posts,
        api_cog,
        harness.interaction,
        tags="tag",
        rating=filters.rating,
        file_type=filters.file_type,
        sort_order=filters.sort_order,
        date_range=filters.date_range,
        max_filesize_mb=filters.max_filesize_mb,
    )
    search.assert_awaited_once_with(content_params=filters)
    assert "posts/2" in panel_text(harness)
    harness.channel_send.assert_awaited_once()


def test_recent_media_history_is_bounded_and_reservations_are_owned() -> None:
    """Bound successful history and protect foreign reservations."""
    history = RecentMedia(capacity=2)
    first, second = object(), object()
    assert history.reserve_random(1, ["a"], first) == "a"
    assert history.reserve_random(1, ["a"], second) is None
    history.release(1, "a", second)
    assert history.is_reserved(1, "a")
    assert not history.contains(1, "a")
    history.confirm(1, "a", second, message_id=122, post_id=55)
    assert history.post_for_message(1, 122) is None
    history.confirm(1, "a", first, message_id=123, post_id=56)
    assert not history.is_reserved(1, "a")
    assert history.contains(1, "a")
    assert history.post_for_message(1, 123) == 56
    assert history.post_for_message(2, 123) is None
    assert history.reserve_random(2, ["b"], second) == "b"
    history.confirm(2, "b", second, message_id=124, post_id=57)
    assert history.reserve_random(3, ["c"], first) == "c"
    history.confirm(3, "c", first, message_id=125, post_id=58)
    assert not history.contains(1, "a")
    assert history.post_for_message(1, 123) is None
    assert history.post_for_message(2, 124) == 57
    assert not history.contains(2, "a")
    with pytest.raises(ValueError, match="positive"):
        _ = RecentMedia(capacity=0)


async def test_duplicate_history_is_per_channel(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A previously sent result cannot shadow an unseen one or affect another chat."""
    search = AsyncMock(return_value=[post(1)])
    monkeypatch.setattr(api_cog.bot.api_client, "get_content", search)
    await invoke(api_cog.posts, api_cog, InteractionHarness().interaction)
    search.return_value = [post(1), replace(post(2), content_id=22)]
    second = InteractionHarness()
    await invoke(api_cog.posts, api_cog, second.interaction)
    assert "posts/22" in panel_text(second)
    third = InteractionHarness()
    third.interaction.channel = double(
        discord.TextChannel, id=999, is_nsfw=lambda: True, send=third.channel_send
    )
    await invoke(api_cog.posts, api_cog, third.interaction)
    third.channel_send.assert_awaited_once()


async def test_retry_budget_stops_after_three_unsendable_candidates(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Retry a capped subset of the same returned search without recording failures."""
    search = AsyncMock(return_value=[post(i) for i in range(1, 5)])
    download = AsyncMock(side_effect=MediaError(MediaFailure.DOWNLOAD_LIMIT_EXCEEDED))
    monkeypatch.setattr(api_cog.bot.api_client, "get_content", search)
    monkeypatch.setattr(api_cog.bot.api_client, "download_file", download)
    monkeypatch.setattr(secrets, "choice", min)
    harness = InteractionHarness()

    async def select(**kwargs: object) -> None:
        view = kwargs["view"]
        if isinstance(view, DecisionView):
            await view.complete(harness.interaction, MediaChoice.ANOTHER)

    harness.edit_original.side_effect = select
    await invoke(api_cog.posts, api_cog, harness.interaction)
    assert download.await_count == 3
    assert "download limit" in panel_text(harness)
    harness.channel_send.assert_not_awaited()
    assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))

    download.side_effect = None
    download.return_value = b"ready"
    retry = InteractionHarness()
    await invoke(api_cog.posts, api_cog, retry.interaction)
    assert "posts/1" in panel_text(retry)


@pytest.mark.parametrize("accept_mp4", [True, False])
async def test_api_gif_decision_uses_alternate_or_releases_on_expiry(
    *,
    api_cog: ApiCog,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    accept_mp4: bool,
) -> None:
    """A staged GIF can be converted once, or released when the decision expires."""
    gif = replace(post(1), file=replace(post(1).file, extension="gif"))
    monkeypatch.setattr(
        api_cog.bot.api_client, "get_content", AsyncMock(return_value=[gif])
    )
    oversized = FileTooLargeError(7, 4, original_size=10)
    alternative = PreparedAttachment(b"mp4", ".mp4", original_size=10)
    encode = AsyncMock(side_effect=[oversized, alternative])
    monkeypatch.setattr(ApiCompressor, "prepare_file", encode)
    harness = InteractionHarness()
    harness.interaction.filesize_limit = 4
    if not accept_mp4:
        monkeypatch.setattr(DecisionView, "wait", AsyncMock(return_value=True))

    async def choose(**kwargs: object) -> None:
        view = kwargs["view"]
        if isinstance(view, DecisionView):
            assert "transparency" in str(kwargs["content"])
            assert len(view.children) == 2
            if accept_mp4:
                await view.complete(harness.interaction, MediaChoice.MP4)

    harness.edit_original.side_effect = choose
    await invoke(api_cog.posts, api_cog, harness.interaction)
    assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))
    if accept_mp4:
        assert encode.await_args is not None
        assert encode.await_args.kwargs["gif_to_mp4"] is True
        assert "Media sent successfully" in panel_text(harness)
    else:
        encode.assert_awaited_once()
        assert "decision expired" in panel_text(harness)
        harness.channel_send.assert_not_awaited()
        retry = InteractionHarness()
        await invoke(api_cog.posts, api_cog, retry.interaction)
        retry.channel_send.assert_awaited_once()


async def test_missing_encoder_does_not_cycle_candidates(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A global encoder failure ends the operation with a private explanation."""
    monkeypatch.setattr(
        api_cog.bot.api_client,
        "get_content",
        AsyncMock(return_value=[post(1), post(2)]),
    )
    prepare = AsyncMock(
        side_effect=PreparationError(PreparationFailure.ENCODER_UNAVAILABLE)
    )
    monkeypatch.setattr(ApiCompressor, "prepare_file", prepare)
    harness = InteractionHarness()
    harness.interaction.filesize_limit = 4
    await invoke(api_cog.posts, api_cog, harness.interaction)
    prepare.assert_awaited_once()
    assert "temporarily unavailable" in panel_text(harness)
    harness.channel_send.assert_not_awaited()
