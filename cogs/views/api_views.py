"""Discord presentation for media API commands."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import TYPE_CHECKING, Protocol, Self, override

import aiohttp
import discord
from discord import Interaction
from discord.utils import escape_markdown

from core.diagnostics import log_operation_error
from core.discord_interaction_utils import NO_MENTIONS, nsfw_context_error
from core.exceptions import APIError
from core.models.enums import Category

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from core.models import Tag
    from core.models.media_content import PostDetails

logger = logging.getLogger(__name__)
MAX_EMBED_SIZE = 6000
_MAX_TAG_PAGE = 750
_POST_RATINGS = {"s": "Safe", "q": "Questionable", "e": "Explicit"}
_UNAVAILABLE = "Unavailable"
_TAG_PREVIEW_LIMIT = 15
_TAG_LENGTH = 72
_GENERAL_TAG_PREVIEW_LIMIT = 7
_SOURCE_PREVIEW_LIMIT = 3


def post_info_embed(post: PostDetails, url: str | None) -> discord.Embed:
    """Render validated post metadata with the canonical post page as its link."""
    dimensions = (
        f"{post.width} × {post.height}"
        if post.width is not None and post.height is not None
        else _UNAVAILABLE
    )
    fields = (
        ("Rating", _POST_RATINGS[post.rating]),
        ("Artists", _post_tags(post.artists, limit=_TAG_PREVIEW_LIMIT)),
        (
            "Format",
            post.extension.upper() if post.extension is not None else _UNAVAILABLE,
        ),
        ("Resolution", dimensions),
        ("Size", _post_number(post.size, suffix=" bytes")),
        (
            "Published",
            discord.utils.format_dt(post.created_at, "D")
            if post.created_at is not None
            else _UNAVAILABLE,
        ),
        ("Score", _post_number(post.score)),
        ("Favorites", _post_number(post.favorites)),
        ("Comments", _post_number(post.comments)),
    )
    embed = discord.Embed(title=f"Post #{post.content_id}", url=url)
    for name, value in fields:
        _ = embed.add_field(name=name, value=value)
    if post.duration is not None:
        _ = embed.add_field(name="Duration", value=f"{post.duration:.2f} s")
    if post.uploader_name is not None and (uploader := _post_label(post.uploader_name)):
        _ = embed.add_field(name="Uploaded by", value=f"`{uploader}`")
    if post.up_score is not None or post.down_score is not None:
        downvotes = abs(post.down_score) if post.down_score is not None else None
        _ = embed.add_field(
            name="Votes",
            value=f"↑ {_post_number(post.up_score)} · ↓ {_post_number(downvotes)}",
        )
    _add_post_sources_and_tags(embed, post)
    return embed


def _add_post_sources_and_tags(embed: discord.Embed, post: PostDetails) -> None:
    if post.source_sites is not None and post.source_sites:
        sites = ", ".join(
            f"`{site}`" for site in post.source_sites[:_SOURCE_PREVIEW_LIMIT]
        )
        if len(post.source_sites) > _SOURCE_PREVIEW_LIMIT:
            sites += ", …"
        _ = embed.add_field(name="Source sites", value=sites, inline=False)
    for name, tags, limit, inline in (
        ("Characters", post.characters, _TAG_PREVIEW_LIMIT, True),
        ("Series", post.series, _TAG_PREVIEW_LIMIT, True),
        ("Species", post.species, _TAG_PREVIEW_LIMIT, True),
        ("General tags", post.general_tags, _GENERAL_TAG_PREVIEW_LIMIT, False),
    ):
        if tags is not None and tags:
            _ = embed.add_field(
                name=name, value=_post_tags(tags, limit=limit), inline=inline
            )


def _post_number(value: int | None, *, suffix: str = "") -> str:
    return f"{value:,}{suffix}" if value is not None else _UNAVAILABLE


def _post_label(text: str) -> str:
    # Keep tag punctuation that is safe inside a Discord inline code span.
    return "".join(
        char if char.isalnum() or char in " _-.()+&'!%=~" else " "
        for char in text[:_TAG_LENGTH]
    ).strip()


def _post_tags(tags: Sequence[str] | None, *, limit: int) -> str:
    if tags is None:
        return _UNAVAILABLE
    names: list[str] = []
    omitted = len(tags) > limit
    remaining = 1024 - len(", …")  # Reserve room for the omission marker.
    for tag in tags[:limit]:
        name = _post_label(tag)
        if not name:
            continue
        span = f"`{name}`"
        units = len(span.encode("utf-16-le")) // 2
        if units > remaining:
            omitted = True
            break
        names.append(span)
        remaining -= units + len(", ")
    if omitted:
        names.append("…")
    return ", ".join(names) or _UNAVAILABLE


class ActionButton(discord.ui.Button["TagSearchView"]):
    """Bind a typed action through the supported Button callback override."""

    def __init__(
        self, label: str, action: Callable[[Interaction], Awaitable[None]]
    ) -> None:
        """Initialize a labeled button with its async action."""
        super().__init__(label=label, style=discord.ButtonStyle.secondary, row=1)
        self.action: Callable[[Interaction], Awaitable[None]] = action

    @override
    async def callback(self, interaction: Interaction) -> None:
        await self.action(interaction)


class CategorySelect(discord.ui.Select["TagSearchView"]):
    """Dispatch a category selection using a typed callback."""

    def __init__(
        self,
        options: Sequence[discord.SelectOption],
        action: Callable[[Interaction], Awaitable[None]],
    ) -> None:
        """Initialize the category menu and its async action."""
        super().__init__(
            placeholder="Filter by Category",
            options=list(options),
            min_values=1,
            max_values=1,
            row=0,
        )
        self.action: Callable[[Interaction], Awaitable[None]] = action

    @override
    async def callback(self, interaction: Interaction) -> None:
        await self.action(interaction)


# The view depends only on tag lookup, not the full HTTP client.
# pylint: disable-next=too-few-public-methods
class TagAPIClientProtocol(Protocol):
    """Protocol for the subset of API client methods required by tag views."""

    async def get_tags(
        self,
        search: str | None = None,
        category: Category | None = None,
        order: str = "count",
        limit: int = 75,
        page: int | str | None = None,
    ) -> list[Tag]:
        """Fetch tags with optional filters and pagination."""
        ...


class TagSearchModal(discord.ui.Modal, title="Search Tags"):
    """Modal for entering tag search queries."""

    query: discord.ui.TextInput[Self] = discord.ui.TextInput[Self](
        label="Search Query",
        placeholder="e.g. pokemon, nintendo* (supports wildcard *)",
        required=False,
        max_length=100,
    )

    def __init__(self, view: TagSearchView) -> None:
        """Initialize the modal with a reference to the parent view."""
        super().__init__()
        self.view: TagSearchView = view

    @override
    # discord.ui.Modal.on_submit(self, interaction) matches installed SDK source.
    # pylint: disable-next=arguments-differ
    async def on_submit(self, interaction: Interaction) -> None:
        """Handle modal submission."""
        if await self.view.interaction_check(interaction):
            await self.view.update_query(interaction, self.query.value)


# The view owns query state, concurrent display coordination and UI components.
# pylint: disable-next=too-many-instance-attributes
class TagSearchView(discord.ui.View):
    """Interactive view for browsing and searching tags."""

    def __init__(
        self,
        api_client: TagAPIClientProtocol,
        query: str = "",
        category: Category | None = None,
        *,
        owner_id: int,
    ) -> None:
        """Initialize the view with state and components."""
        super().__init__(timeout=300)
        self.api_client: TagAPIClientProtocol = api_client
        self.owner_id: int = owner_id
        self.query: str = query
        self.category: Category | None = category
        self.page: int = 1
        self.limit: int = 25
        self._revision: int = 0
        self._display_lock: asyncio.Lock = asyncio.Lock()

        self._rebuild_controls()

    @override
    async def interaction_check(self, interaction: Interaction) -> bool:
        """Keep controls with their initiator in an age-appropriate context."""
        text = (
            "This search belongs to another user."
            if interaction.user.id != self.owner_id
            else nsfw_context_error(interaction)
        )
        if text is None:
            return True
        _ = await interaction.response.send_message(
            text, ephemeral=True, allowed_mentions=NO_MENTIONS
        )
        return False

    def _rebuild_controls(self) -> None:
        """Refresh the category selection and pagination controls."""
        _ = self.clear_items()
        options = [
            discord.SelectOption(
                label="All Categories",
                value="all",
                default=self.category is None,
            ),
        ]
        options.extend(
            discord.SelectOption(
                label=cat.name.title(),
                value=str(cat.value),
                default=self.category == cat,
            )
            for cat in Category
            if cat != Category.INVALID
        )

        self.category_select: CategorySelect = CategorySelect(
            options, self._on_category_select
        )
        _ = self.add_item(self.category_select)

        self.search_btn: ActionButton = ActionButton("Search", self._on_search_click)
        self.search_btn.style = discord.ButtonStyle.primary
        _ = self.add_item(self.search_btn)

        self.prev_btn: ActionButton = ActionButton("Previous", self._on_prev_click)
        self.prev_btn.disabled = self.page <= 1
        _ = self.add_item(self.prev_btn)

        self.next_btn: ActionButton = ActionButton("Next", self._on_next_click)
        self.next_btn.disabled = self.page >= _MAX_TAG_PAGE
        _ = self.add_item(self.next_btn)

    async def _on_category_select(self, interaction: Interaction) -> None:
        value = self.category_select.values[0]
        self.category = Category(int(value)) if value != "all" else None
        self.page = 1
        await self.update_display(interaction)

    async def _on_search_click(self, interaction: Interaction) -> None:
        modal = TagSearchModal(self)
        if self.query:
            modal.query.default = self.query
        _ = await interaction.response.send_modal(modal)

    async def _on_prev_click(self, interaction: Interaction) -> None:
        self.page = max(1, self.page - 1)
        await self.update_display(interaction)

    async def _on_next_click(self, interaction: Interaction) -> None:
        if self.page >= _MAX_TAG_PAGE:
            _ = await interaction.response.defer()
            return
        self.page += 1
        await self.update_display(interaction)

    async def update_query(self, interaction: Interaction, new_query: str) -> None:
        """Update the search query and refresh display."""
        self.query = new_query
        self.page = 1
        await self.update_display(interaction)

    async def update_display(self, interaction: Interaction) -> None:
        """Fetch data and update the message."""
        self._revision += 1
        revision = self._revision
        if not interaction.response.is_done():
            _ = await interaction.response.defer()

        try:
            results = await self.api_client.get_tags(
                search=self.query,
                category=self.category,
                limit=self.limit,
                page=self.page,
            )
            async with self._display_lock:
                if revision != self._revision:
                    return
                self._rebuild_controls()
                embed = self._build_embed()
                self._populate_embed(embed, results)
                _ = embed.set_footer(text=f"Page {self.page} | Use * for wildcards")
                _ = await interaction.edit_original_response(
                    content=None, embed=embed, view=self, allowed_mentions=NO_MENTIONS
                )
        except (
            APIError,
            aiohttp.ClientError,
            TimeoutError,
            ValueError,
            discord.HTTPException,
        ) as error:
            log_operation_error(logger, "/t lookup or display", error, unexpected=False)
            if revision == self._revision:
                with contextlib.suppress(discord.HTTPException, OSError):
                    _ = await interaction.edit_original_response(
                        content="Failed to update tags.",
                        embed=None,
                        view=None,
                        allowed_mentions=NO_MENTIONS,
                    )

    def _build_embed(self) -> discord.Embed:
        """Build base embed including active filters."""
        embed = discord.Embed(
            title="Tag Search",
            color=discord.Color.blue(),
            timestamp=discord.utils.utcnow(),
        )
        filter_desc: list[str] = []
        if self.query:
            filter_desc.append(f"**Query**: `{self.query}`")
        if self.category is not None:
            filter_desc.append(f"**Category**: {self.category.name.title()}")

        embed.description = (
            " | ".join(filter_desc) if filter_desc else "Showing all tags"
        )
        return embed

    def _populate_embed(self, embed: discord.Embed, results: Sequence[Tag]) -> None:
        """Populate embed fields and button states from API results."""
        if not results:
            _ = embed.add_field(
                name="No Results", value="Try a different query or filter."
            )
            self.next_btn.disabled = True
            return

        for tag in results:
            name_text, value_text = self._format_tag_field(tag)
            if len(embed) + len(name_text) + len(value_text) > MAX_EMBED_SIZE - 100:
                break
            _ = embed.add_field(name=name_text, value=value_text, inline=True)

        if len(results) < self.limit:
            self.next_btn.disabled = True

    def _format_tag_field(self, tag: Tag) -> tuple[str, str]:
        """Create embed-safe field text for a tag row."""
        category_name = tag.category.name.title()
        name_text = escape_markdown(tag.name, as_needed=True)[:256]
        value_text = f"__{category_name}__×{tag.post_count:,}"[:1024]
        return name_text, value_text
