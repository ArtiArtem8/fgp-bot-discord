"""Interactive view components for API tag-search workflows."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Protocol, Self

import discord
from discord import Interaction
from discord.utils import escape_markdown

from core.models.enums import Category

if TYPE_CHECKING:
    from core.models import Tag, TagResponse

logger = logging.getLogger(__name__)
MAX_EMBED_SIZE = 6000


class TagAPIClientProtocol(Protocol):
    """Protocol for the subset of API client methods required by tag views."""

    async def get_tags(
        self,
        search: str | None = None,
        category: Category | None = None,
        order: str = "count",
        limit: int = 75,
        page: int | str | None = None,
    ) -> TagResponse:
        """Fetch tags with optional filters and pagination."""
        ...


class TagSearchModal(discord.ui.Modal, title="Search Tags"):
    """Modal for entering tag search queries."""

    query = discord.ui.TextInput[Self](
        label="Search Query",
        placeholder="e.g. pokemon, nintendo* (supports wildcard *)",
        required=False,
        max_length=100,
    )

    def __init__(self, view: TagSearchView) -> None:
        """Initialize the modal with a reference to the parent view."""
        super().__init__()
        self.view = view

    async def on_submit(self, interaction: Interaction) -> None:
        """Handle modal submission."""
        await self.view.update_query(interaction, self.query.value)


class TagSearchView(discord.ui.View):
    """Interactive view for browsing and searching tags."""

    def __init__(
        self,
        api_client: TagAPIClientProtocol,
        query: str = "",
        category: Category | None = None,
    ) -> None:
        """Initialize the view with state and components."""
        super().__init__(timeout=300)
        self.api_client = api_client
        self.query = query
        self.category = category
        self.page = 1
        self.limit = 25

        self._init_category_select()
        self._update_buttons()

    def _init_category_select(self) -> None:
        """Initialize the category select menu."""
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

        self.category_select = discord.ui.Select[Self](
            placeholder="Filter by Category",
            options=options,
            min_values=1,
            max_values=1,
            row=0,
        )
        self.category_select.callback = self._on_category_select

    def _update_buttons(self) -> None:
        """Update the state of pagination and search buttons."""
        self.clear_items()

        self._init_category_select()
        self.add_item(self.category_select)

        self.search_btn = discord.ui.Button[Self](
            label="Search",
            style=discord.ButtonStyle.primary,
            row=1,
        )
        self.search_btn.callback = self._on_search_click
        self.add_item(self.search_btn)

        self.prev_btn = discord.ui.Button[Self](
            label="Previous",
            style=discord.ButtonStyle.secondary,
            disabled=self.page <= 1,
            row=1,
        )
        self.prev_btn.callback = self._on_prev_click
        self.add_item(self.prev_btn)

        self.next_btn = discord.ui.Button[Self](
            label="Next",
            style=discord.ButtonStyle.secondary,
            row=1,
        )
        self.next_btn.callback = self._on_next_click
        self.add_item(self.next_btn)

    async def _on_category_select(self, interaction: Interaction) -> None:
        value = self.category_select.values[0]
        self.category = Category(int(value)) if value != "all" else None
        self.page = 1
        await self.update_display(interaction)

    async def _on_search_click(self, interaction: Interaction) -> None:
        modal = TagSearchModal(self)
        if self.query:
            modal.query.default = self.query
        await interaction.response.send_modal(modal)

    async def _on_prev_click(self, interaction: Interaction) -> None:
        self.page = max(1, self.page - 1)
        await self.update_display(interaction)

    async def _on_next_click(self, interaction: Interaction) -> None:
        self.page += 1
        await self.update_display(interaction)

    async def update_query(self, interaction: Interaction, new_query: str) -> None:
        """Update the search query and refresh display."""
        self.query = new_query
        self.page = 1
        await self.update_display(interaction)

    async def update_display(self, interaction: Interaction) -> None:
        """Fetch data and update the message."""
        if not interaction.response.is_done():
            await interaction.response.defer()

        self._update_buttons()
        try:
            results = await self.api_client.get_tags(
                search=self.query,
                category=self.category,
                limit=self.limit,
                page=self.page,
            )
            embed = self._build_embed()
            self._populate_embed(embed, results)
            embed.set_footer(text=f"Page {self.page} | Use * for wildcards")
            await interaction.edit_original_response(embed=embed, view=self)
        except Exception:
            logger.exception("Error updating tag view")
            await interaction.followup.send("Failed to update tags.", ephemeral=True)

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
        if self.category:
            filter_desc.append(f"**Category**: {self.category.name.title()}")

        embed.description = (
            " | ".join(filter_desc) if filter_desc else "Showing all tags"
        )
        return embed

    def _populate_embed(self, embed: discord.Embed, results: TagResponse) -> None:
        """Populate embed fields and button states from API results."""
        if not results:
            embed.add_field(name="No Results", value="Try a different query or filter.")
            self.next_btn.disabled = True
            return

        for tag in results:
            name_text, value_text = self._format_tag_field(tag)
            if len(embed) + len(name_text) + len(value_text) > MAX_EMBED_SIZE - 100:
                break
            embed.add_field(name=name_text, value=value_text, inline=True)

        if len(results) < self.limit:
            self.next_btn.disabled = True

    def _format_tag_field(self, tag: Tag) -> tuple[str, str]:
        """Create embed-safe field text for a tag row."""
        category_name = self._resolve_category_name(tag.category)
        name_text = escape_markdown(tag.name, as_needed=True)[:256]
        value_text = f"__{category_name}__×{tag.post_count:,}"[:1024]
        return name_text, value_text

    def _resolve_category_name(self, category_value: object) -> str:
        """Resolve category value to display string."""
        if not isinstance(category_value, int | str):
            return "Unknown"
        try:
            return Category(int(category_value)).name.title()
        except (TypeError, ValueError):
            return "Unknown"
