"""Discord cog providing API-based commands for interacting with booru-like service."""

import contextlib
import io
import logging
import secrets
from typing import Self

import aiohttp
import aiohttp.client_exceptions
import discord
from discord import Interaction, app_commands
from discord.ext import commands
from discord.utils import escape_markdown

from core.api_client import APIError, ContentParams
from core.api_compressor import ApiCompressor
from core.enums import Category, DateRange, FileType, Rating, SortOrder
from core.exceptions import FileTooLargeError
from main import FGPBot

logger = logging.getLogger(__name__)
MAX_MESSAGE_LENGTH = 1990
MAX_EMBED_SIZE = 6000


class TagSearchModal(discord.ui.Modal, title="Search Tags"):
    """Modal for entering tag search queries."""

    query = discord.ui.TextInput[Self](
        label="Search Query",
        placeholder="e.g. pokemon, nintendo* (supports wildcard *)",
        required=False,
        max_length=100,
    )

    def __init__(self, view: "TagSearchView") -> None:
        """Initialize the modal with a reference to the parent view.

        :param TagSearchView view: The parent view instance.
        """
        super().__init__()
        self.view = view

    async def on_submit(self, interaction: Interaction) -> None:
        """Handle modal submission."""
        await self.view.update_query(interaction, self.query.value)


class TagSearchView(discord.ui.View):
    """Interactive view for browsing and searching tags."""

    def __init__(
        self,
        cog: "ApiCog",
        base_interaction: Interaction,
        query: str = "",
        category: Category | None = None,
    ) -> None:
        """Initialize the view with state and components.

        :param ApiCog cog: The cog instance for API access.
        :param Interaction base_interaction: The initial interaction.
        :param str query: Initial search query.
        :param Category | None category: Initial category filter.
        """
        super().__init__(timeout=300)
        self.cog = cog
        self.base_interaction = base_interaction
        self.query = query
        self.category = category
        self.page = 1
        self.limit = 25  # Tags per page (Embed limit is 25 fields)

        # Initialize components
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
        """Update the state of pagination buttons."""
        self.clear_items()

        # Ensure category select is up to date
        self._init_category_select()
        self.add_item(self.category_select)

        # Search Button
        self.search_btn = discord.ui.Button[Self](
            label="Search",
            style=discord.ButtonStyle.primary,
            row=1,
        )
        self.search_btn.callback = self._on_search_click
        self.add_item(self.search_btn)

        # Navigation Buttons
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

        try:
            self._update_buttons()

            results = await self.cog.bot.api_client.get_tags(
                search=self.query,
                category=self.category,
                limit=self.limit,
                page=self.page,
            )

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

            if not results:
                embed.add_field(
                    name="No Results",
                    value="Try a different query or filter.",
                )
                self.next_btn.disabled = True
            else:
                for tag in results:
                    cat_name = (
                        Category(tag.category).name.title()
                        if tag.category in Category
                        else "Unknown"
                    )
                    name_text = escape_markdown(tag.name, as_needed=True)[:256]
                    value_text = f"__{cat_name}__×{tag.post_count:,}"[:1024]

                    if (
                        len(embed) + len(name_text) + len(value_text)
                        > MAX_EMBED_SIZE - 100
                    ):
                        break

                    embed.add_field(
                        name=name_text,
                        value=value_text,
                        inline=True,
                    )

                if len(results) < self.limit:
                    self.next_btn.disabled = True

            embed.set_footer(text=f"Page {self.page} | Use * for wildcards")

            await interaction.edit_original_response(embed=embed, view=self)

        except Exception:
            logger.exception("Error updating tag view")
            await interaction.followup.send("Failed to update tags.", ephemeral=True)


class ApiCog(commands.Cog):
    """Provides commands for fetching media and tags from a booru-like API."""

    def __init__(self, bot: FGPBot) -> None:
        """Initialize the ApiCog with a reference to the bot instance.

        :param FGPBot bot: The bot instance this cog is attached to
        """
        self.bot = bot
        self._compressor = ApiCompressor()
        self._active_users: set[int] = set()

    def _get_random_emoji(self, guild: discord.Guild | None) -> discord.Emoji:
        """Retrieve a random static emoji from the guild or the bot's emojis.

        :param discord.Guild | None guild: The guild to fetch emojis from,
        or None for bot emojis.
        :return discord.Emoji: A randomly selected static emoji.
        """
        return secrets.choice(
            [
                emoji
                for emoji in (guild.emojis if guild else self.bot.emojis)
                if not emoji.animated and emoji.available
            ],
        )

    def _log_command(self, interaction: Interaction) -> None:
        """Log a command invocation.

        :param Interaction interaction: The interaction context.
        """
        logger.debug(
            "%(user_name)s#%(user_discriminator)s called command %(command_name)s "
            "in channel %(channel_name)s of guild %(guild_name)s",
            {
                "user_name": interaction.user.name,
                "user_discriminator": interaction.user.discriminator,
                "command_name": interaction.command.name if interaction.command else "",
                "channel_name": interaction.channel.name
                if not isinstance(interaction.channel, discord.DMChannel)
                and interaction.channel
                else "DM",
                "guild_name": interaction.guild if interaction.guild else "N/A",
            },
        )

    async def _validate_context(self, interaction: Interaction) -> bool:
        """Validate the command context (Channel type, NSFW, Whitelist).

        Sends an ephemeral error message if validation fails.

        :param Interaction interaction: The interaction to validate.
        :return bool: True if valid, False otherwise.
        """
        # 1. Channel Type Check
        if interaction.channel is None or isinstance(
            interaction.channel,
            (discord.GroupChannel, discord.Thread),
        ):
            msg = f"You are not in channel {self._get_random_emoji(interaction.guild)}"
            await interaction.response.send_message(msg, ephemeral=True)
            return False

        # 2. NSFW Check
        if (
            not isinstance(interaction.channel, discord.DMChannel)
            and not interaction.channel.nsfw
        ):
            emoji = self._get_random_emoji(interaction.guild)
            msg = f"You are not in an NSFW channel. {emoji}"
            await interaction.response.send_message(msg, ephemeral=True)
            return False

        # 3. Whitelist Check (Placeholder)
        # TODO: Add proper whitelist implementation
        if (
            interaction.user.id != self.bot.owner_id and False  # noqa: SIM223
        ):
            await interaction.response.send_message(
                "Вы не в белом списке",
                ephemeral=True,
            )
            return False

        return True

    async def _handle_api_error(
        self,
        interaction: Interaction,
        error: Exception,
    ) -> None:
        """Handle exceptions during API interaction with robust fallback.

        :param Interaction interaction: The interaction context.
        :param Exception error: The exception that occurred.
        """
        try:
            if isinstance(error, FileTooLargeError):
                await interaction.followup.send(
                    f"File too large ({error.size_mb:.1f}MB), cannot compress further",
                )
            elif isinstance(error, APIError):
                await interaction.followup.send("API Error occurred, try again later")
            elif isinstance(error, aiohttp.client_exceptions.ClientConnectorError):
                await interaction.followup.send("Connection Error, try again later")
            else:
                logger.exception("Failed to get posts")
                message = await interaction.followup.send(
                    "Failed to get posts",
                    wait=True,
                )
                await message.delete(delay=60)
        except discord.HTTPException:
            pass

    @app_commands.command(name="e", description="Get a picture with advanced filtering")
    @app_commands.describe(
        tags="Tags to search for (space-separated)",
        rating=("Rating filter"),
        file_type=("File type filter (webm - WebM video)"),
        sort_order=("Sorting method\n(+ _asc suffixes for reverse)"),
        date_range=("Filter posts from the last X days"),
        max_filesize_mb=("Max file size in MB (e.g. 10)"),
    )
    async def posts(  # noqa: PLR0913
        self,
        interaction: Interaction,
        tags: str = "",
        rating: Rating | None = None,
        file_type: FileType | None = None,
        sort_order: SortOrder | None = SortOrder.ID_DESC,
        date_range: DateRange | None = None,
        max_filesize_mb: int | None = None,
    ) -> None:
        """Fetch and send a random media post from the API based on search criteria.

        :param Interaction interaction: Discord interaction object
        :param str tags: Space-separated search tags (default: "")
        :param Rating | None rating: Content rating filter (default: None)
        :param FileType | None file_type: Media type filter (default: None)
        :param SortOrder | None sort_order: Result ordering method (default: ID_DESC)
        :param DateRange | None date_range: Time range filter (default: None)
        :param int | None max_filesize_mb: Max file size in MB (default: None)
        """
        self._log_command(interaction)
        if not await self._validate_context(interaction):
            return

        if interaction.user.id in self._active_users:
            await interaction.response.send_message(
                "You have a pending request, please wait.",
                ephemeral=True,
            )
            return

        self._active_users.add(interaction.user.id)
        await interaction.response.defer(thinking=True)
        try:
            params = ContentParams(
                tags=tags.split(),
                rating=rating,
                file_type=file_type,
                sort_order=sort_order,
                date_range=date_range,
                max_filesize_mb=max_filesize_mb,
            )
            res = await self.bot.api_client.get_content(content_params=params)
            if len(res.posts) == 0:
                emoji = self._get_random_emoji(interaction.guild)
                await interaction.followup.send(
                    f"No posts found {emoji}",
                    ephemeral=True,
                )
                return
            random_res = secrets.choice(res.posts)
            data = await self.bot.api_client.download_file(random_res.file.url)
            filename = f"{random_res.file.hash}.{random_res.file.extension}"
            result = await self._compressor.compress_if_needed(data, filename)

            with contextlib.suppress(discord.NotFound, discord.HTTPException):
                await interaction.followup.send(
                    file=discord.File(
                        io.BytesIO(result.data),
                        filename=result.filename,
                    ),
                )
                return

            logger.warning(
                "Interaction token expired/invalid, falling back to channel.send",
            )
            if interaction.channel:
                with contextlib.suppress(discord.HTTPException):
                    await interaction.channel.send(  # type: ignore[attr-defined]
                        file=discord.File(
                            io.BytesIO(result.data),
                            filename=result.filename,
                        ),
                        content=interaction.user.mention,
                    )

        except Exception as e:
            await self._handle_api_error(interaction, e)
        finally:
            self._active_users.discard(interaction.user.id)

    @app_commands.command(name="t", description="Search tags")
    async def tags(
        self,
        interaction: Interaction,
        search: str = "",
        category: Category | None = None,
    ) -> None:
        """Search and retrieve tags from the API with optional category filtering.

        :param Interaction interaction: Discord interaction object
        :param str search: Search term for tag names, defaults to ""
        :param Category | None category: Tag category to filter by, defaults to None
        """
        self._log_command(interaction)
        if not await self._validate_context(interaction):
            return

        await interaction.response.defer(thinking=True, ephemeral=True)

        view = TagSearchView(self, interaction, search, category)
        # Initial display
        await view.update_display(interaction)


async def setup(bot: FGPBot) -> None:
    """Add the ApiCog to the bot.

    It relies on the bot's api_client

    :param FGPBot bot: The bot instance to add the cog to.
    """
    await bot.add_cog(ApiCog(bot))
