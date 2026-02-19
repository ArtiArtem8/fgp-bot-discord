"""Discord cog providing API-based commands for interacting with booru-like service."""

import contextlib
import io
import logging
import secrets

import aiohttp
import aiohttp.client_exceptions
import discord
from discord import Interaction, app_commands
from discord.ext import commands

from cogs.views import TagSearchView
from core.api_client import APIError, ContentParams
from core.api_compressor import ApiCompressor
from core.discord_interaction_utils import (
    get_random_static_emoji,
    log_command_invocation,
)
from core.exceptions import FileTooLargeError
from core.models.enums import Category, DateRange, FileType, Rating, SortOrder
from main import FGPBot

logger = logging.getLogger(__name__)
MAX_MESSAGE_LENGTH = 1990


class ApiCog(commands.Cog):
    """Provides commands for fetching media and tags from a booru-like API."""

    def __init__(self, bot: FGPBot) -> None:
        """Initialize the ApiCog with a reference to the bot instance.

        :param FGPBot bot: The bot instance this cog is attached to
        """
        self.bot = bot
        self._compressor = ApiCompressor()
        self._active_users: set[int] = set()

    def _get_random_emoji(self, guild: discord.Guild | None) -> str:
        """Retrieve a random static emoji from the guild or the bot's emojis.

        :param discord.Guild | None guild: The guild to fetch emojis from,
        or None for bot emojis.
        :return str: A randomly selected static emoji.
        """
        return get_random_static_emoji(guild, self.bot.emojis)

    def _log_command(self, interaction: Interaction) -> None:
        """Log a command invocation.

        :param Interaction interaction: The interaction context.
        """
        log_command_invocation(logger, interaction)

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

        except Exception as e:  # noqa: BLE001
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

        view = TagSearchView(
            api_client=self.bot.api_client,
            query=search,
            category=category,
        )
        # Initial display
        await view.update_display(interaction)


async def setup(bot: FGPBot) -> None:
    """Add the ApiCog to the bot.

    It relies on the bot's api_client

    :param FGPBot bot: The bot instance to add the cog to.
    """
    await bot.add_cog(ApiCog(bot))
