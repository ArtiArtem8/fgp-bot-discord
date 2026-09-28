"""Command-level API regression tests with mocked external boundaries."""

import asyncio
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, cast
from unittest.mock import AsyncMock

import aiohttp
import discord
import pytest

from cogs.api_cog import ApiCog
from core.api_client import MediaAPIClient
from core.api_compressor import ApiCompressor, CompressionResult
from core.exceptions import APIError, FileTooLargeError
from core.models import ContentResponse
from core.services.recent_media import RecentMedia
from main import FGPBot
from tests.doubles import InteractionHarness, double

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable


async def invoke_posts(cog: ApiCog, interaction: discord.Interaction) -> None:
    """Discord stores an unbound cog callback but types it as a bound callback."""
    callback = cast(
        "Callable[[ApiCog, discord.Interaction], Awaitable[None]]", cog.posts.callback
    )
    await callback(cog, interaction)


@pytest.fixture(name="api_cog")
async def api_cog_fixture(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[ApiCog]:
    """Use a real bot with only its external API replaced."""
    bot = FGPBot()
    client = double(
        MediaAPIClient,
        close=AsyncMock(),
        get_content=AsyncMock(return_value=ContentResponse(posts=[])),
        download_file=AsyncMock(return_value=b"downloaded"),
    )

    def get_client(_bot: FGPBot) -> MediaAPIClient:
        return client

    monkeypatch.setattr(FGPBot, "api_client", property(get_client))
    cog = ApiCog(bot)
    try:
        yield cog
    finally:
        await bot.close()


def expired_error() -> discord.NotFound:
    """Use a response spec that matches Discord's HTTP exception boundary."""
    response = double(aiohttp.ClientResponse, status=404, reason="Not Found")
    return discord.NotFound(response, "Unknown interaction")


async def test_no_results_remain_ephemeral(*, api_cog: ApiCog) -> None:
    """An expired interaction must never expose a private reply in the channel."""
    harness = InteractionHarness()
    harness.defer.side_effect = expired_error()
    harness.followup.side_effect = expired_error()
    await invoke_posts(api_cog, harness.interaction)
    harness.followup.assert_awaited_once()
    assert harness.followup.call_args is not None
    assert harness.followup.call_args.kwargs["ephemeral"] is True
    harness.channel_send.assert_not_awaited()


@pytest.mark.parametrize("has_posts", [False, True])
async def test_deferred_visibility_contract(
    *,
    api_cog: ApiCog,
    single_post: ContentResponse,
    monkeypatch: pytest.MonkeyPatch,
    has_posts: bool,
) -> None:
    """The first followup inherits defer privacy; media uses a new public message."""
    harness = InteractionHarness()
    initial_private: bool | None = None
    responses: list[tuple[bool, bool]] = []

    async def defer(*, thinking: bool, ephemeral: bool = False) -> None:
        nonlocal initial_private
        assert thinking
        initial_private = ephemeral

    async def followup(
        *,
        content: str = "",
        ephemeral: bool = False,
        file: discord.File | None = None,
    ) -> None:
        assert initial_private is not None
        assert content or file is not None
        private = initial_private if not responses else ephemeral
        responses.append((private, file is not None))

    harness.defer.side_effect = defer
    harness.followup.side_effect = followup
    monkeypatch.setattr(
        api_cog.bot.api_client,
        "get_content",
        AsyncMock(return_value=single_post if has_posts else ContentResponse(posts=[])),
    )
    await invoke_posts(api_cog, harness.interaction)
    assert responses == (
        [(True, False), (False, True)] if has_posts else [(True, False)]
    )


async def test_failed_defer_does_not_lock_user(*, api_cog: ApiCog) -> None:
    """A subsequent request is accepted after defer fails."""
    first, second = InteractionHarness(), InteractionHarness()
    first.defer.side_effect = RuntimeError("defer failed")
    await invoke_posts(api_cog, first.interaction)
    await invoke_posts(api_cog, second.interaction)
    second.defer.assert_awaited_once_with(thinking=True, ephemeral=True)
    second.respond.assert_not_awaited()


@pytest.mark.parametrize(
    "error",
    [
        APIError(),
        FileTooLargeError(15 * 1024 * 1024, 10 * 1024 * 1024),
        RuntimeError("failed"),
    ],
)
async def test_request_errors_fall_back_when_token_expires(
    *,
    api_cog: ApiCog,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
) -> None:
    """Public request failures still notify the user after token expiration."""
    harness = InteractionHarness()
    harness.followup.side_effect = expired_error()
    monkeypatch.setattr(
        api_cog.bot.api_client, "get_content", AsyncMock(side_effect=error)
    )
    await invoke_posts(api_cog, harness.interaction)
    harness.channel_send.assert_awaited_once()


async def test_duplicate_request_and_cancellation(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Concurrent duplicates are rejected and cancellation permits another request."""
    entered, release = asyncio.Event(), asyncio.Event()

    async def get_content(**_kwargs: object) -> ContentResponse:
        entered.set()
        _ = await release.wait()
        return ContentResponse(posts=[])

    monkeypatch.setattr(api_cog.bot.api_client, "get_content", get_content)
    first, second, third = (
        InteractionHarness(),
        InteractionHarness(),
        InteractionHarness(),
    )
    async with asyncio.timeout(2):
        task = asyncio.create_task(invoke_posts(api_cog, first.interaction))
        try:
            _ = await entered.wait()
            await invoke_posts(api_cog, second.interaction)
            second.respond.assert_awaited_once_with(
                "You have a pending request, please wait.", ephemeral=True
            )
        finally:
            _ = task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        release.set()
        await invoke_posts(api_cog, third.interaction)
        third.defer.assert_awaited_once()


async def test_file_retry_has_readable_bytes(
    *, api_cog: ApiCog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed webhook upload must not consume the retry attachment."""
    response = ContentResponse.model_validate(
        {
            "posts": [
                {
                    "id": 1,
                    "file": {
                        "size": 3,
                        "md5": "abc",
                        "url": "https://example.invalid/file.png",
                        "ext": "png",
                    },
                    "rating": "s",
                }
            ]
        }
    )
    monkeypatch.setattr(
        api_cog.bot.api_client, "get_content", AsyncMock(return_value=response)
    )
    monkeypatch.setattr(
        ApiCompressor,
        "compress_if_needed",
        AsyncMock(
            return_value=CompressionResult(
                b"abc", "abc.png", was_compressed=False, original_size=3, final_size=3
            )
        ),
    )
    harness = InteractionHarness()

    async def failed_send(
        *, file: discord.File | None = None, **_kwargs: object
    ) -> None:
        if file is None:
            return
        assert file.fp.read() == b"abc"
        file.close()
        raise expired_error()

    async def channel_send(*, content: str, file: discord.File) -> discord.Message:
        assert content == "@tester"
        assert file.fp.read() == b"abc"
        return double(discord.Message)

    harness.followup.side_effect = failed_send
    harness.channel_send.side_effect = channel_send
    await invoke_posts(api_cog, harness.interaction)
    harness.channel_send.assert_awaited_once()


@pytest.mark.parametrize(
    "channel", [None, double(discord.TextChannel, nsfw=False), double(discord.Thread)]
)
async def test_context_rejected_before_network(
    *, api_cog: ApiCog, channel: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Unsupported or non-NSFW channels are rejected before calling the API."""
    harness = InteractionHarness()
    monkeypatch.setattr(harness.interaction, "channel", channel)
    await invoke_posts(api_cog, harness.interaction)
    harness.respond.assert_awaited_once()
    harness.defer.assert_not_awaited()


@pytest.fixture(name="single_post")
def single_post_fixture() -> ContentResponse:
    """Represent a narrow API search that always returns one image."""
    return ContentResponse.model_validate(
        {
            "posts": [
                {
                    "id": 1,
                    "file": {
                        "size": 3,
                        "md5": "abc",
                        "url": "https://example.invalid/a.png",
                        "ext": "png",
                    },
                    "rating": "s",
                }
            ]
        }
    )


@pytest.mark.parametrize("same_channel", [True, False])
async def test_media_duplicates_are_scoped_to_chat(
    *,
    api_cog: ApiCog,
    single_post: ContentResponse,
    monkeypatch: pytest.MonkeyPatch,
    same_channel: bool,
) -> None:
    """A repeat is explained without downloading; a different chat can receive it."""
    monkeypatch.setattr(
        api_cog.bot.api_client, "get_content", AsyncMock(return_value=single_post)
    )
    download = AsyncMock(return_value=b"abc")
    monkeypatch.setattr(api_cog.bot.api_client, "download_file", download)
    first, second = InteractionHarness(), InteractionHarness()
    if not same_channel:
        monkeypatch.setattr(
            second.interaction,
            "channel",
            double(discord.TextChannel, id=999, nsfw=True),
        )
    await invoke_posts(api_cog, first.interaction)
    download.reset_mock()
    await invoke_posts(api_cog, second.interaction)
    assert second.followup.call_args is not None
    if same_channel:
        download.assert_not_awaited()
        assert "already sent" in str(second.followup.call_args.kwargs["content"])
        assert "file" not in second.followup.call_args.kwargs
    else:
        download.assert_awaited_once()
        assert isinstance(second.followup.call_args.kwargs["file"], discord.File)


async def test_concurrent_users_cannot_send_same_api_image(
    *,
    api_cog: ApiCog,
    single_post: ContentResponse,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A second user waits for the first upload before checking channel history."""
    monkeypatch.setattr(
        api_cog.bot.api_client, "get_content", AsyncMock(return_value=single_post)
    )
    first, second = InteractionHarness(), InteractionHarness()
    monkeypatch.setattr(second.interaction, "user", double(discord.User, id=789))
    uploading, release, second_started = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )

    async def upload(*, file: discord.File | None = None, **_kwargs: object) -> None:
        if file is None:
            return
        assert file.filename == "abc.png"
        uploading.set()
        _ = await release.wait()

    async def request_again() -> None:
        second_started.set()
        await invoke_posts(api_cog, second.interaction)

    first.followup.side_effect = upload
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        _ = tasks.create_task(invoke_posts(api_cog, first.interaction))
        _ = await uploading.wait()
        _ = tasks.create_task(request_again())
        _ = await second_started.wait()
        release.set()
    assert first.followup.call_args is not None
    assert "file" in first.followup.call_args.kwargs
    assert second.followup.call_args is not None
    assert "already sent" in str(second.followup.call_args.kwargs["content"])


async def test_failed_media_send_can_be_retried(
    *,
    api_cog: ApiCog,
    single_post: ContentResponse,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only a confirmed upload enters duplicate history."""
    monkeypatch.setattr(
        api_cog.bot.api_client, "get_content", AsyncMock(return_value=single_post)
    )
    first, second = InteractionHarness(), InteractionHarness()
    first.followup.side_effect = [None, expired_error(), None]
    first.channel_send.side_effect = expired_error()
    await invoke_posts(api_cog, first.interaction)
    await invoke_posts(api_cog, second.interaction)
    assert second.followup.call_args is not None
    assert isinstance(second.followup.call_args.kwargs["file"], discord.File)


def test_recent_media_history_is_bounded() -> None:
    """Oldest successful pairs are evicted without mixing channels."""
    history = RecentMedia(capacity=2)
    history.remember(1, "a")
    history.remember(2, "b")
    history.remember(1, "a")
    history.remember(3, "c")
    assert history.contains(1, "a")
    assert not history.contains(2, "b")
    assert not history.contains(2, "a")
    with pytest.raises(ValueError, match="positive"):
        _ = RecentMedia(capacity=0)


async def test_random_search_exhausts_all_unseen_candidates_before_reporting_repeat(
    *, api_cog: ApiCog, single_post: ContentResponse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A mixed result list supplies every unseen image before reporting exhaustion."""
    first_post = single_post.posts[0]
    second_post = first_post.model_copy(
        update={
            "content_id": 2,
            "file": first_post.file.model_copy(update={"hash": "def"}),
        }
    )
    third_post = first_post.model_copy(
        update={
            "content_id": 3,
            "file": first_post.file.model_copy(update={"hash": "ghi"}),
        }
    )
    get_content = AsyncMock(return_value=single_post)
    monkeypatch.setattr(api_cog.bot.api_client, "get_content", get_content)
    download = AsyncMock(return_value=b"image")
    monkeypatch.setattr(api_cog.bot.api_client, "download_file", download)
    initial = InteractionHarness()
    await invoke_posts(api_cog, initial.interaction)
    get_content.return_value = ContentResponse(
        posts=[first_post, second_post, third_post]
    )
    filenames: set[str] = set()
    for _ in range(2):
        harness = InteractionHarness()
        await invoke_posts(api_cog, harness.interaction)
        assert harness.followup.call_args is not None
        file = harness.followup.call_args.kwargs["file"]
        assert isinstance(file, discord.File)
        filenames.add(file.filename)
    assert filenames == {"def.png", "ghi.png"}
    download.reset_mock()
    exhausted = InteractionHarness()
    await invoke_posts(api_cog, exhausted.interaction)
    download.assert_not_awaited()
    assert exhausted.followup.call_args is not None
    assert "All returned files" in str(exhausted.followup.call_args.kwargs["content"])
