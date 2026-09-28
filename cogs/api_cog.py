"""Discord cog providing API-based commands for interacting with booru-like service."""

from __future__ import annotations

import contextlib
import io
import logging
import secrets
from typing import TYPE_CHECKING

import aiohttp
import aiohttp.client_exceptions
import discord
from discord import Interaction, app_commands
from discord.ext import commands

from cogs.views import TagSearchView
from core.api_client import ContentParams
from core.api_compressor import ApiCompressor
from core.discord_interaction_utils import (
    get_random_static_emoji,
    log_command_invocation,
)
from core.exceptions import APIError, FileTooLargeError
from core.models.enums import Category, DateRange, FileType, Rating, SortOrder
from core.services.recent_media import RecentMedia

if TYPE_CHECKING:
    from collections.abc import Sequence

    from core.models import MediaContent
    from main import FGPBot

logger = logging.getLogger(__name__)


class ApiCog(commands.Cog):
    """Provides commands for fetching media and tags from a booru-like API."""

    def __init__(self, bot: FGPBot) -> None:
        """Initialize the ApiCog with a reference to the bot instance.

        :param FGPBot bot: The bot instance this cog is attached to
        """
        self.bot: FGPBot = bot
        self._compressor: ApiCompressor = ApiCompressor()
        self._active_users: set[int] = set()
        self._recent_media: RecentMedia = RecentMedia()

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

    def _get_fallback_channel(
        self,
        interaction: Interaction,
    ) -> discord.abc.Messageable | None:
        """Return a channel that can accept fallback messages.

        :param Interaction interaction: Interaction to inspect.
        :return FallbackMessageable | None: Messageable channel or None.
        """
        channel = interaction.channel
        if isinstance(channel, discord.abc.Messageable):
            return channel
        return None

    async def _defer_response(
        self,
        interaction: Interaction,
        *,
        thinking: bool = False,
        ephemeral: bool = False,
    ) -> bool:
        """Attempt to defer an interaction and tolerate expired tokens.

        :param Interaction interaction: Interaction to acknowledge.
        :param bool thinking: Whether Discord should show the thinking state.
        :param bool ephemeral: Whether the deferred response should be ephemeral.
        :return bool: True when defer succeeded or was already completed.
        """
        defer_kwargs: dict[str, bool] = {"thinking": thinking}
        if ephemeral:
            defer_kwargs["ephemeral"] = True

        try:
            _ = await interaction.response.defer(**defer_kwargs)
        except discord.InteractionResponded:
            return True
        except discord.NotFound:
            logger.warning(
                "Interaction expired before defer; public replies may use the channel",
            )
            return False
        return True

    async def _send_text_with_fallback(
        self,
        interaction: Interaction,
        *,
        content: str,
        wait: bool = False,
        ephemeral: bool = False,
    ) -> tuple[bool, discord.Message | discord.WebhookMessage | None]:
        """Send text followup response with fallback to channel.send.

        :param Interaction interaction: Interaction to respond to.
        :param str content: Text content.
        :param bool wait: Whether to wait for a sent message object.
        :param bool ephemeral: Whether the followup should be ephemeral.
        :return tuple[bool, discord.Message | discord.WebhookMessage | None]:
            A tuple of (sent_via_followup, sent_message).
        """
        message: discord.WebhookMessage | None = None
        try:
            if wait:
                if ephemeral:
                    message = await interaction.followup.send(
                        content=content,
                        ephemeral=True,
                        wait=True,
                    )
                else:
                    message = await interaction.followup.send(
                        content=content,
                        wait=True,
                    )
            elif ephemeral:
                await interaction.followup.send(
                    content=content,
                    ephemeral=True,
                )
            else:
                await interaction.followup.send(content=content)
        except (discord.NotFound, discord.HTTPException):
            logger.warning(
                "Interaction token expired/invalid, falling back to channel.send",
            )
        else:
            return True, message

        if ephemeral:
            return False, None
        channel = self._get_fallback_channel(interaction)
        if channel is None:
            return False, None

        with contextlib.suppress(discord.HTTPException):
            channel_message = await channel.send(
                content=f"{interaction.user.mention} {content}",
            )
            return False, channel_message

        return False, None

    async def _send_file_with_fallback(
        self,
        interaction: Interaction,
        *,
        file: discord.File,
    ) -> bool:
        """Send file followup response with fallback to channel.send.

        :param Interaction interaction: Interaction to respond to.
        :param discord.File file: File attachment to send.
        :return bool: True when the file was sent successfully.
        """
        try:
            await interaction.followup.send(file=file)
        except (discord.NotFound, discord.HTTPException):
            logger.warning(
                "Interaction token expired/invalid, falling back to channel.send",
            )
        else:
            return True

        channel = self._get_fallback_channel(interaction)
        if channel is None:
            return False

        # Webhook.send closes the supplied File even on error; own a fresh wrapper.
        file.reset()
        with (
            contextlib.suppress(discord.HTTPException),
            contextlib.closing(
                discord.File(file.fp, filename=file.filename)
            ) as retry_file,
        ):
            _ = await channel.send(content=interaction.user.mention, file=retry_file)
            return True

        return False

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
            _ = await interaction.response.send_message(msg, ephemeral=True)
            return False

        # 2. NSFW Check
        if (
            not isinstance(interaction.channel, discord.DMChannel)
            and not interaction.channel.nsfw
        ):
            emoji = self._get_random_emoji(interaction.guild)
            msg = f"You are not in an NSFW channel. {emoji}"
            _ = await interaction.response.send_message(msg, ephemeral=True)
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
        if isinstance(error, FileTooLargeError):
            _ = await self._send_text_with_fallback(
                interaction,
                content=(
                    f"File too large ({error.size_mb:.1f}MB), cannot compress further"
                ),
            )
        elif isinstance(error, APIError):
            _ = await self._send_text_with_fallback(
                interaction,
                content="API Error occurred, try again later",
            )
        elif isinstance(error, aiohttp.client_exceptions.ClientConnectorError):
            _ = await self._send_text_with_fallback(
                interaction,
                content="Connection Error, try again later",
            )
        else:
            logger.error("Failed to get posts", exc_info=error)
            sent_via_followup, message = await self._send_text_with_fallback(
                interaction,
                content="Failed to get posts",
                wait=True,
            )
            if sent_via_followup and message is not None:
                await message.delete(delay=60)

    @app_commands.command(name="e", description="Get a picture with advanced filtering")
    @app_commands.describe(
        tags="Tags to search for (space-separated)",
        rating=("Rating filter"),
        file_type=("File type filter (webm - WebM video)"),
        sort_order=("Sorting method\n(+ _asc suffixes for reverse)"),
        date_range=("Filter posts from the last X days"),
        max_filesize_mb=("Max file size in MB (e.g. 10)"),
    )
    # Discord slash options are individual parameters in the public command contract.
    # pylint: disable-next=too-many-arguments
    async def posts(  # noqa: PLR0913
        self,
        interaction: Interaction,
        *,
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
        user_id = interaction.user.id
        self._log_command(interaction)
        if not await self._validate_context(interaction):
            return

        if user_id in self._active_users:
            _ = await interaction.response.send_message(
                "You have a pending request, please wait.",
                ephemeral=True,
            )
            return

        self._active_users.add(user_id)
        try:
            _ = await self._defer_response(interaction, thinking=True, ephemeral=True)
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
                _ = await self._send_text_with_fallback(
                    interaction,
                    content=f"No posts found {emoji}",
                    ephemeral=True,
                )
                return
            # Consume the deferred private response before creating a public upload.
            # Discord inherits the initial visibility for the first followup.
            _ = await self._send_text_with_fallback(
                interaction, content="Search completed.", ephemeral=True
            )
            await self._deliver_random_post(interaction, res.posts)

        # The command boundary reports unexpected failures and always releases the user.
        except Exception as e:  # noqa: BLE001  # pylint: disable=broad-exception-caught
            await self._handle_api_error(interaction, e)
        finally:
            self._active_users.discard(user_id)

    async def _deliver_random_post(
        self, interaction: Interaction, posts: Sequence[MediaContent]
    ) -> None:
        """Choose randomly from unseen files in the complete returned candidate list."""
        if interaction.channel is None:
            return
        channel_id = interaction.channel.id
        async with self._recent_media.lock_for(channel_id):
            unseen = [
                post
                for post in posts
                if not self._recent_media.contains(
                    channel_id, post.file.hash or post.file.url
                )
            ]
            if not unseen:
                text = "All returned files were already sent here. Try different tags."
                _ = await self._send_text_with_fallback(
                    interaction,
                    content=text,
                )
                return
            post = secrets.choice(unseen)
            media_hash = post.file.hash or post.file.url
            data = await self.bot.api_client.download_file(post.file.url)
            filename = f"{post.file.hash}.{post.file.extension}"
            result = await self._compressor.compress_if_needed(data, filename)
            with contextlib.closing(
                discord.File(io.BytesIO(result.data), filename=result.filename)
            ) as attachment:
                sent = await self._send_file_with_fallback(interaction, file=attachment)
            if sent:
                self._recent_media.remember(channel_id, media_hash)
            else:
                _ = await self._send_text_with_fallback(
                    interaction, content="Could not send the file. Please try again."
                )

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

        _ = await interaction.response.defer(thinking=True, ephemeral=True)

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
