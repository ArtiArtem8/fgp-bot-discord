"""Exercise real Discord views through their registered callbacks."""

import asyncio
from unittest.mock import AsyncMock

import discord
import pytest

from cogs.local_cog import LocalCog
from cogs.views.api_views import TagSearchModal, TagSearchView
from cogs.views.local_views import (
    CompressionConfirmationView,
    CompressionOptionView,
    FileInfoPaginationView,
)
from core.api_client import MediaAPIClient
from core.exceptions import APIError
from core.models import FileRecord, Tag
from core.models.enums import Category
from main import FGPBot
from tests.doubles import InteractionHarness, double


@pytest.mark.parametrize(
    ("kind", "label", "expected"),
    [
        ("confirm", "Compress", True),
        ("confirm", "Cancel", False),
        ("options", "Try to Compress", "compress"),
        ("options", "Cancel", False),
    ],
)
async def test_confirmation_callbacks(
    *,
    sample_file_record: FileRecord,
    kind: str,
    label: str,
    expected: object,
) -> None:
    """Every decision acknowledges the interaction exactly once and stops waiting."""
    if kind == "confirm":
        view = CompressionConfirmationView(sample_file_record, 10, 123)
    else:
        view = CompressionOptionView(10, sample_file_record, 123)
    harness = InteractionHarness()
    for item in view.children:
        if isinstance(item, discord.ui.Button) and item.label == label:
            await item.callback(harness.interaction)
    assert view.choice == expected
    assert view.is_finished()
    harness.edit_response.assert_awaited_once()
    harness.defer.assert_not_awaited()
    await view.on_timeout()
    assert view.choice == expected


async def test_completed_confirmation_cannot_be_changed(
    *, sample_file_record: FileRecord
) -> None:
    """A second queued click cannot replace an action already given to the caller."""
    view = CompressionConfirmationView(sample_file_record, 10, 123)
    first, second = InteractionHarness(), InteractionHarness()
    await view.compress.callback(first.interaction)
    await view.cancel.callback(second.interaction)
    assert view.choice is True
    second.respond.assert_awaited_once_with(
        "This operation has already finished.", ephemeral=True
    )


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
    view = TagSearchView(api, category=Category.GENERAL)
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


async def test_tag_navigation_stops_at_last_numbered_page() -> None:
    """A full final page disables Next and can still navigate backward."""
    tags = [
        Tag.model_validate(
            {"id": i, "name": f"tag_{i}", "post_count": 10, "category": 2}
        )
        for i in range(1, 26)
    ]
    get_tags = AsyncMock(return_value=tags)
    view = TagSearchView(double(MediaAPIClient, get_tags=get_tags))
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
    view = TagSearchView(api)
    harness = InteractionHarness()
    harness.done.return_value = True
    await view.update_display(harness.interaction)
    harness.defer.assert_not_awaited()
    if fail:
        harness.followup.assert_awaited_once_with(
            "Failed to update tags.", ephemeral=True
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

    view = TagSearchView(double(MediaAPIClient, get_tags=get_tags))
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
        double(MediaAPIClient, get_tags=AsyncMock(side_effect=TimeoutError()))
    )
    harness = InteractionHarness()
    try:
        await view.update_display(harness.interaction)
        harness.followup.assert_awaited_once_with(
            "Failed to update tags.", ephemeral=True
        )
    finally:
        view.stop()
