"""Exercise API delivery in the original private panel and the public channel."""

import asyncio
import secrets
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock

import aiohttp
import discord
import pytest

from cogs.api_cog import ApiCog
from cogs.views.decision import DecisionView
from core.api_client import ContentParams, MediaAPIClient
from core.api_compressor import ApiCompressor, CompressionResult, CompressorConfig
from core.discord_interaction_utils import report_command_error
from core.exceptions import APIError, MediaError, MediaFailure
from core.models import MediaContent, MediaFile
from core.models.enums import DateRange, FileType, MediaChoice, Rating, SortOrder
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
    cog = ApiCog(double(FGPBot, api_client=client, emojis=[]))
    monkeypatch.setattr(cog, "_compressor", ApiCompressor(CompressorConfig(tmp_path)))
    return cog


def not_found() -> discord.NotFound:
    """Represent an unavailable Discord interaction or channel."""
    return discord.NotFound(
        double(aiohttp.ClientResponse, status=404, reason="Not Found"),
        "Unknown interaction",
    )


def panel_text(harness: InteractionHarness) -> str:
    """Read the terminal edit to the original private response."""
    assert harness.edit_original.call_args is not None
    return str(harness.edit_original.call_args.kwargs["content"])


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
    await invoke(api_cog.posts, api_cog, harness.interaction, tags="private_tag")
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
    assert file.filename == "image.png"
    assert set(kwargs) == {"file", "nonce", "allowed_mentions"}
    mentions = kwargs["allowed_mentions"]
    assert isinstance(mentions, discord.AllowedMentions)
    assert mentions.to_dict() == {"parse": []}
    assert panel_text(harness).splitlines() == [
        "Media sent successfully. 🙂",
        "-# [Original post](<https://posts.invalid/posts/1>)",
    ]
    assert "synthetic" not in panel_text(harness)


@pytest.mark.parametrize("phase", ["defer", "panel", "after_download"])
async def test_expired_interaction_never_sends_media(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    """Preserve fail-closed behavior before and after preparation."""
    harness = InteractionHarness()
    if phase == "defer":
        harness.defer.side_effect = not_found()
    elif phase == "panel":
        harness.edit_original.side_effect = not_found()
    else:
        harness.edit_original.side_effect = [None, None, not_found()]
    search = AsyncMock(return_value=[post(1)])
    monkeypatch.setattr(api_cog.bot.api_client, "get_content", search)
    await invoke(api_cog.posts, api_cog, harness.interaction)
    harness.followup.assert_not_awaited()
    harness.channel_send.assert_not_awaited()
    if phase != "after_download":
        search.assert_not_awaited()
    next_request = InteractionHarness()
    await invoke(api_cog.posts, api_cog, next_request.interaction)
    next_request.channel_send.assert_awaited_once()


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
    "channel", [None, double(discord.TextChannel, nsfw=False), double(discord.Thread)]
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


@pytest.mark.parametrize("failure", [None, not_found(), TimeoutError()])
async def test_delivery_history_tracks_confirmation_before_status(
    *, api_cog: ApiCog, failure: Exception | None
) -> None:
    """Refused and unknown results stay eligible; an acknowledged send is recorded."""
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
        AsyncMock(
            return_value=CompressionResult(
                data=None,
                filename="image.png",
                was_compressed=True,
                original_size=10,
                final_size=6,
                target_size=4,
            )
        ),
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
        AsyncMock(
            return_value=CompressionResult(
                data=None,
                filename="image.png",
                was_compressed=True,
                original_size=8,
                final_size=6,
                target_size=4,
            )
        ),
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
    assert history.reserve(1, "a", first)
    assert not history.reserve(1, "a", second)
    history.release(1, "a", second)
    assert history.is_reserved(1, "a")
    assert not history.contains(1, "a")
    history.confirm(1, "a", first, message_id=123)
    assert not history.is_reserved(1, "a")
    assert history.contains(1, "a")
    history.remember(2, "b")
    history.remember(1, "a")
    history.remember(3, "c")
    assert history.contains(1, "a")
    assert not history.contains(2, "b")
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
        discord.TextChannel, id=999, nsfw=True, send=third.channel_send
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
    standard = CompressionResult(
        data=None,
        filename="animation.gif",
        was_compressed=True,
        original_size=10,
        final_size=7,
        target_size=4,
    )
    alternative = replace(standard, data=b"mp4", filename="video.mp4", final_size=3)
    encode = AsyncMock(side_effect=[standard, alternative])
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
