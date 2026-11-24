"""Exercise real Discord views through their registered callbacks."""

import asyncio
from unittest.mock import AsyncMock

import discord
import pytest

from cogs.local_cog import LocalCog
from cogs.views.api_views import TagSearchModal, TagSearchView
from cogs.views.decision import DecisionView
from cogs.views.local_views import FileInfoPaginationView
from core.api_client import MediaAPIClient
from core.exceptions import APIError
from core.models import FileRecord, Tag
from core.models.enums import Category, MediaChoice
from main import FGPBot
from tests.doubles import InteractionHarness, double


@pytest.mark.parametrize("choice", list(MediaChoice))
async def test_confirmation_callbacks(*, choice: MediaChoice) -> None:
    """Each action acknowledges its component and unblocks the owner exactly once."""
    view = DecisionView(123, choice)
    harness = InteractionHarness()
    await view.children[0].callback(harness.interaction)
    assert view.choice is choice
    assert view.is_finished()
    harness.defer.assert_awaited_once()
    harness.edit_response.assert_not_awaited()
    await view.on_timeout()
    assert view.choice is choice


async def test_completed_confirmation_cannot_be_changed() -> None:
    """A queued second click cannot replace a choice while Discord acknowledges it."""
    view = DecisionView(123, MediaChoice.COMPRESS, MediaChoice.CANCEL)
    first, second = InteractionHarness(), InteractionHarness()
    entered, release = asyncio.Event(), asyncio.Event()

    async def acknowledge() -> None:
        entered.set()
        _ = await release.wait()

    first.defer.side_effect = acknowledge
    async with asyncio.timeout(3), asyncio.TaskGroup() as group:
        _ = group.create_task(view.children[0].callback(first.interaction))
        _ = await entered.wait()
        await view.children[1].callback(second.interaction)
        release.set()
    assert view.choice is MediaChoice.COMPRESS
    second.respond.assert_awaited_once()
    assert second.respond.call_args is not None
    assert second.respond.call_args.kwargs["ephemeral"] is True


async def test_file_pagination_wraps_and_stops(
    *, sample_file_record: FileRecord
) -> None:
    """Pagination displays the right footer and removes controls when stopped."""
    presenter = LocalCog(double(FGPBot, emojis=[]))
    records = [sample_file_record, sample_file_record]
    view = FileInfoPaginationView(records, presenter)
    records.clear()
    harness = InteractionHarness()
    assert "Page 1/2" in (view.get_current_embed(harness.interaction).footer.text or "")
    for label, expected in (
        ("Prev", "Page 2/2"),
        ("Next", "Page 1/2"),
        ("Stop", "Page 1/2"),
    ):
        for item in view.children:
            if isinstance(item, discord.ui.Button) and item.label == label:
                await item.callback(harness.interaction)
        assert expected in (
            view.get_current_embed(harness.interaction).footer.text or ""
        )
    assert view.is_finished()
    await view.on_timeout()
    assert all(
        item.disabled for item in view.children if isinstance(item, discord.ui.Button)
    )
    with pytest.raises(ValueError, match="at least one"):
        _ = FileInfoPaginationView([], presenter)


async def test_tag_view_filters_and_navigation() -> None:
    """General category zero is displayed, and query changes reset pagination."""
    tags = [
        Tag.model_validate({"id": 1, "name": "cat", "post_count": 10, "category": 0})
    ]
    get_tags = AsyncMock(return_value=tags)
    api = double(MediaAPIClient, get_tags=get_tags)
    view = TagSearchView(api, owner_id=123, category=Category.GENERAL)
    harness = InteractionHarness()
    await view.update_display(harness.interaction)
    get_tags.assert_awaited_once_with(
        search="", category=Category.GENERAL, limit=25, page=1
    )
    assert view.next_btn.disabled
    assert harness.edit_original.call_args is not None
    embed = harness.edit_original.call_args.kwargs["embed"]
    assert isinstance(embed, discord.Embed)
    assert "General" in (embed.description or "")
    assert any(option.value == "2" for option in view.category_select.options)
    await view.next_btn.callback(harness.interaction)
    assert view.page == 2
    await view.prev_btn.callback(harness.interaction)
    assert view.page == 1
    await view.update_query(harness.interaction, "cat*")
    assert view.query == "cat*"
    await view.search_btn.callback(harness.interaction)
    harness.send_modal.assert_awaited_once()
    modal = TagSearchModal(view)
    await modal.on_submit(harness.interaction)
    view.stop()


async def test_tag_controls_reject_foreign_actor_and_changed_channel(
    *, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Buttons and the search modal keep lookup access with the eligible owner."""
    get_tags = AsyncMock()
    view = TagSearchView(double(MediaAPIClient, get_tags=get_tags), owner_id=700)
    foreign = InteractionHarness()
    assert not await view.interaction_check(foreign.interaction)
    await TagSearchModal(view).on_submit(foreign.interaction)
    get_tags.assert_not_awaited()
    owner = InteractionHarness()
    monkeypatch.setattr(owner.interaction, "user", double(discord.User, id=700))
    assert await view.interaction_check(owner.interaction)
    channel = double(discord.TextChannel, is_nsfw=lambda: False)
    monkeypatch.setattr(owner.interaction, "channel", channel)
    assert not await view.interaction_check(owner.interaction)
    owner.respond.assert_awaited_once()
    assert owner.respond.call_args is not None
    assert owner.respond.call_args.kwargs["ephemeral"] is True
    get_tags.assert_not_awaited()
    view.stop()


async def test_tag_navigation_stops_at_last_numbered_page() -> None:
    """A full final page disables Next and can still navigate backward."""
    tags = [
        Tag.model_validate(
            {"id": i, "name": f"tag_{i}", "post_count": 10, "category": 2}
        )
        for i in range(1, 26)
    ]
    get_tags = AsyncMock(return_value=tags)
    view = TagSearchView(double(MediaAPIClient, get_tags=get_tags), owner_id=123)
    harness = InteractionHarness()
    view.page = 749
    await view.update_display(harness.interaction)
    assert not view.next_btn.disabled
    next_button = view.next_btn
    await next_button.callback(harness.interaction)
    assert view.page == 750
    assert view.next_btn.disabled
    get_tags.reset_mock()
    await next_button.callback(InteractionHarness().interaction)
    get_tags.assert_not_awaited()
    await view.prev_btn.callback(harness.interaction)
    assert view.page == 749
    assert not view.next_btn.disabled
    view.stop()


@pytest.mark.parametrize("fail", [True, False])
async def test_tag_view_empty_and_failed_response(*, fail: bool) -> None:
    """Empty searches disable Next; API failure sends a private error."""
    api = double(
        MediaAPIClient,
        get_tags=AsyncMock(
            return_value=[],
            side_effect=APIError("api failed") if fail else None,
        ),
    )
    view = TagSearchView(api, owner_id=123)
    harness = InteractionHarness()
    harness.done.return_value = True
    await view.update_display(harness.interaction)
    harness.defer.assert_not_awaited()
    if fail:
        harness.followup.assert_not_awaited()
        assert harness.edit_original.call_args is not None
        assert (
            harness.edit_original.call_args.kwargs["content"]
            == "Failed to update tags."
        )
    else:
        assert view.next_btn.disabled
    view.stop()


async def test_slow_tag_result_cannot_replace_new_search() -> None:
    """Out-of-order API responses keep the most recent user query on screen."""
    old_started, release_old = asyncio.Event(), asyncio.Event()

    async def get_tags(
        *, search: str, category: Category | None, limit: int, page: int
    ) -> list[Tag]:
        assert category is None
        assert limit == 25
        assert page == 1
        if search == "old":
            old_started.set()
            _ = await release_old.wait()
        return [
            Tag.model_validate(
                {"id": 1, "name": search, "post_count": 10, "category": 0}
            )
        ]

    view = TagSearchView(double(MediaAPIClient, get_tags=get_tags), owner_id=123)
    old, new = InteractionHarness(), InteractionHarness()
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        _ = tasks.create_task(view.update_query(old.interaction, "old"))
        _ = await old_started.wait()
        await view.update_query(new.interaction, "new")
        release_old.set()
    old.edit_original.assert_not_awaited()
    new.edit_original.assert_awaited_once()
    assert new.edit_original.call_args is not None
    embed = new.edit_original.call_args.kwargs["embed"]
    assert isinstance(embed, discord.Embed)
    assert embed.fields[0].name == "new"
    view.stop()


async def test_tag_view_reports_request_timeout() -> None:
    """An acknowledged search timeout produces a private failure response."""
    view = TagSearchView(
        double(MediaAPIClient, get_tags=AsyncMock(side_effect=TimeoutError())),
        owner_id=123,
    )
    harness = InteractionHarness()
    try:
        await view.update_display(harness.interaction)
        harness.followup.assert_not_awaited()
        assert harness.edit_original.call_args is not None
        assert (
            harness.edit_original.call_args.kwargs["content"]
            == "Failed to update tags."
        )
    finally:
        view.stop()
