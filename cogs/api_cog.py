"""Discord commands for searching media and tags."""

from __future__ import annotations

import asyncio
import contextlib
import io
import logging
from typing import TYPE_CHECKING, Literal, override

import aiohttp
import discord
from discord import Interaction, app_commands
from discord.ext import commands

from cogs.views import TagSearchView
from cogs.views.decision import DecisionView
from core.api_client import ContentParams
from core.api_compressor import ApiCompressor, CompressionResult
from core.discord_interaction_utils import (
    NO_MENTIONS,
    delivery_limit,
    get_random_static_emoji,
    log_command_invocation,
    nsfw_context_error,
    send_public_media,
    update_private_status,
)
from core.exceptions import MEDIA_FAILURE_TEXT, APIError, MediaError, MediaFailure
from core.models.enums import (
    Category,
    DateRange,
    FileType,
    MediaChoice,
    Rating,
    SortOrder,
)
from core.services.recent_media import RecentMedia
from utils.media.errors import PreparationError, PreparationFailure
from utils.task_utils import cancel_owned_tasks

if TYPE_CHECKING:
    from pathlib import Path

    from core.models import MediaContent
    from main import FGPBot

logger = logging.getLogger(__name__)
_MAX_REQUESTS = 4
_MAX_CANDIDATES = 3
_REQUEST_TIMEOUT = 540


class ApiCog(commands.Cog):
    """Search for media and deliver it from a private interaction."""

    def __init__(self, bot: FGPBot) -> None:
        """Bind the Discord bot and process-local request state."""
        self.bot: FGPBot = bot
        self._compressor: ApiCompressor = ApiCompressor()
        self._active_users: dict[int, asyncio.Task[object]] = {}
        self._recent_media: RecentMedia = RecentMedia()

    @override
    async def cog_unload(self) -> None:
        """Cancel and drain active requests before the API client closes."""
        await cancel_owned_tasks(self._active_users.values())

    def _with_emoji(self, interaction: Interaction, content: str) -> str:
        """Put a random static emoji beside the status, above details and links."""
        first, newline, details = content.partition("\n")
        emoji = get_random_static_emoji(interaction.guild, self.bot.emojis)
        return f"{first} {emoji}{newline}{details}"

    async def _update_status(
        self,
        interaction: Interaction,
        content: str,
        *,
        view: discord.ui.View | None = None,
    ) -> None:
        """Refresh the original private panel with the bot's usual emoji."""
        _ = await update_private_status(
            interaction, self._with_emoji(interaction, content), view=view
        )

    async def _validate_context(self, interaction: Interaction) -> bool:
        """Require an NSFW channel or a direct message."""
        error = nsfw_context_error(interaction)
        if error is None:
            return True
        _ = await interaction.response.send_message(
            self._with_emoji(interaction, error),
            ephemeral=True,
            allowed_mentions=NO_MENTIONS,
        )
        return False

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
        log_command_invocation(logger, interaction)
        if not await self._validate_context(interaction):
            return
        task = asyncio.current_task()
        if task is None:
            msg = "The API command requires a running task"
            raise RuntimeError(msg)
        user_id = interaction.user.id
        if user_id in self._active_users or len(self._active_users) >= _MAX_REQUESTS:
            text = (
                "You have a pending request, please wait."
                if user_id in self._active_users
                else "Media requests are busy. Please try again later."
            )
            _ = await interaction.response.send_message(
                text, ephemeral=True, allowed_mentions=NO_MENTIONS
            )
            return

        self._active_users[user_id] = task
        try:
            _ = await interaction.response.defer(thinking=True, ephemeral=True)
            params = ContentParams(
                tags=tags.split(),
                rating=rating,
                file_type=file_type,
                sort_order=sort_order,
                date_range=date_range,
                max_filesize_mb=max_filesize_mb,
            )
            await self._run_request(interaction, params)
        except (discord.HTTPException, OSError) as error:
            logger.warning("Media interaction unavailable (%s)", type(error).__name__)
        finally:
            del self._active_users[user_id]

    async def _run_request(
        self, interaction: Interaction, params: ContentParams
    ) -> None:
        """Drive the private panel within one fixed request deadline."""
        try:
            async with asyncio.timeout(_REQUEST_TIMEOUT) as preparation_deadline:
                await self._update_status(interaction, "Searching for posts...")
                posts = await self.bot.api_client.get_content(content_params=params)
                if not posts:
                    await self._update_status(
                        interaction, "No downloadable posts found"
                    )
                    return
                await self._deliver_random_post(
                    interaction, posts, preparation_deadline
                )
        except MediaError as error:
            logger.warning("API media request ended (%s)", error.reason.value)
            if error.reason is not MediaFailure.INTERACTION_EXPIRED:
                await self._finish_status(interaction, MEDIA_FAILURE_TEXT[error.reason])
        except TimeoutError:
            await self._finish_status(interaction, "The media request timed out.")
        except (APIError, aiohttp.ClientError) as error:
            logger.warning("Post search failed (%s)", type(error).__name__)
            text = (
                "API Error occurred, try again later"
                if isinstance(error, APIError)
                else "Connection Error, try again later"
            )
            await self._finish_status(interaction, text)
        except OSError as error:
            logger.warning("API media storage failed (%s)", type(error).__name__)
            await self._finish_status(
                interaction, MEDIA_FAILURE_TEXT[MediaFailure.STORAGE_ERROR]
            )

    async def _finish_status(self, interaction: Interaction, content: str) -> None:
        """Treat a final private edit as best effort after the outcome is known."""
        with contextlib.suppress(MediaError):
            await self._update_status(interaction, content)

    async def _deliver_random_post(
        self,
        interaction: Interaction,
        posts: list[MediaContent],
        preparation_deadline: asyncio.Timeout,
    ) -> None:
        """Reserve each candidate, releasing it on every unconfirmed exit."""
        channel = interaction.channel
        if channel is None:
            raise MediaError(MediaFailure.DELIVERY_FORBIDDEN)
        channel_id = channel.id
        remaining = {post.file.hash: post for post in posts}
        owner = object()
        for attempt in range(_MAX_CANDIDATES):
            key = await self._recent_media.reserve_random(channel_id, remaining, owner)
            if key is None:
                break
            post = remaining.pop(key)
            can_retry = attempt + 1 < _MAX_CANDIDATES and any(
                self._recent_media.available(channel_id, other) for other in remaining
            )
            try:
                result = await self._prepare_post(
                    interaction, post, can_retry=can_retry
                )
                if result is MediaChoice.ANOTHER:
                    continue
                if result is None:
                    return
                # Keep the upload deadline distinct from the preparation deadline.
                preparation_deadline.reschedule(None)
                message = await self._deliver_post(interaction, result)
                self._recent_media.confirm(
                    channel_id, key, owner, message_id=message.id
                )
                await self._show_success(interaction, post, result)
                return
            finally:
                self._recent_media.release(channel_id, key, owner)

        if len(remaining) != len({post.file.hash for post in posts}):
            text = "No more available results within this request."
        elif any(self._recent_media.is_reserved(channel_id, key) for key in remaining):
            text = (
                "Other requests are preparing the remaining results. Try again shortly."
            )
        else:
            text = "All returned files were already sent here. Try different tags."
        await self._finish_status(interaction, text)

    async def _prepare_post(
        self, interaction: Interaction, post: MediaContent, *, can_retry: bool
    ) -> CompressionResult | Literal[MediaChoice.ANOTHER] | None:
        """Download and prepare one candidate, staging large files for decisions."""
        await self._update_status(interaction, "Downloading media...")
        try:
            data = await self.bot.api_client.download_file(post.file.url)
        except MediaError as error:
            if error.reason not in (
                MediaFailure.DOWNLOAD_LIMIT_EXCEEDED,
                PreparationFailure.SOURCE_MISSING,
            ):
                raise
            choice = await self._choose(
                interaction, MEDIA_FAILURE_TEXT[error.reason], can_retry=can_retry
            )
            return choice if choice is MediaChoice.ANOTHER else None
        if not data:
            choice = await self._choose(
                interaction,
                MEDIA_FAILURE_TEXT[PreparationFailure.INVALID_MEDIA],
                can_retry=can_retry,
            )
            return choice if choice is MediaChoice.ANOTHER else None
        suffix = f".{post.file.extension.lower()}"
        limit = delivery_limit(interaction)
        if len(data) <= limit:
            return await self._compressor.compress_if_needed(
                data, f"source{suffix}", target_size=limit
            )
        sizes = f"{len(data) / 2**20:.1f} MiB, limit {limit / 2**20:.1f} MiB"
        await self._update_status(interaction, f"Compressing media... ({sizes})")
        async with self._compressor.staged_source(data, suffix) as source:
            del data
            result = await self._prepare_candidate(
                interaction, source, can_retry=can_retry
            )
            if result is MediaChoice.MP4:
                await self._update_status(interaction, "Preparing an MP4...")
                result = await self._prepare_candidate(
                    interaction, source, can_retry=can_retry, gif_to_mp4=True
                )
            return result if result is not MediaChoice.MP4 else None

    async def _prepare_candidate(
        self,
        interaction: Interaction,
        source: Path,
        *,
        can_retry: bool,
        gif_to_mp4: bool = False,
    ) -> CompressionResult | Literal[MediaChoice.ANOTHER, MediaChoice.MP4] | None:
        """Turn preparation outcomes into applicable private actions."""
        can_convert = False
        try:
            result = await self._compressor.prepare_file(
                source, target_size=delivery_limit(interaction), gif_to_mp4=gif_to_mp4
            )
        except PreparationError as error:
            logger.info("API candidate preparation failed (%s)", error.reason.value)
            if error.reason is PreparationFailure.ENCODER_UNAVAILABLE:
                raise MediaError(PreparationFailure.ENCODER_UNAVAILABLE) from error
            text = MEDIA_FAILURE_TEXT[error.reason]
        else:
            if result.data is not None:
                return result
            text = (
                "The file is still too large after compression. "
                f"Original {result.original_size / 2**20:.1f} MiB, "
                f"best {result.final_size / 2**20:.1f} MiB, "
                f"limit {result.target_size / 2**20:.1f} MiB."
            )
            can_convert = source.suffix == ".gif" and not gif_to_mp4
        choice = await self._choose(
            interaction, text, can_retry=can_retry, can_convert=can_convert
        )
        if choice is MediaChoice.MP4 and not gif_to_mp4:
            return choice
        return choice if choice is MediaChoice.ANOTHER else None

    async def _choose(
        self,
        interaction: Interaction,
        content: str,
        *,
        can_retry: bool,
        can_convert: bool = False,
    ) -> MediaChoice | None:
        """Wait for a finite one-shot decision outside the encoder and chat lock."""
        choices: list[MediaChoice] = []
        if can_retry:
            choices.append(MediaChoice.ANOTHER)
        if can_convert:
            choices.append(MediaChoice.MP4)
            content += "\nMP4 can lose transparency and may play without looping."
        if not choices:
            await self._finish_status(interaction, content)
            return None
        view = DecisionView(interaction.user.id, *choices, MediaChoice.CANCEL)
        try:
            await self._update_status(interaction, content, view=view)
            _ = await view.wait()
        finally:
            view.stop()
        if view.choice is None:
            await self._finish_status(interaction, "The media decision expired.")
        elif view.choice is MediaChoice.CANCEL:
            await self._finish_status(interaction, "The operation was cancelled.")
        return view.choice

    async def _deliver_post(
        self, interaction: Interaction, result: CompressionResult
    ) -> discord.Message:
        """Upload only after the private panel and caller context are revalidated."""
        if result.data is None or result.final_size > delivery_limit(interaction):
            raise MediaError(MediaFailure.SIZE_LIMIT_EXCEEDED)
        await self._update_status(interaction, "Sending media...")
        with (
            io.BytesIO(result.data) as stream,
            contextlib.closing(
                discord.File(stream, filename=result.filename)
            ) as attachment,
        ):
            return await send_public_media(interaction, attachment, nsfw=True)

    async def _show_success(
        self, interaction: Interaction, post: MediaContent, result: CompressionResult
    ) -> None:
        """Link only the confirmed post from the private panel."""
        text = "Media sent successfully."
        if result.was_compressed:
            original = result.original_size / 2**20
            final = result.final_size / 2**20
            text += f"\n{original:.1f} MiB → {final:.1f} MiB"
        url = self.bot.api_client.canonical_post_url(post.content_id)
        if url is not None:
            text += f"\n-# [Original post](<{url}>)"
        await self._finish_status(interaction, text)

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
        log_command_invocation(logger, interaction)
        if not await self._validate_context(interaction):
            return

        _ = await interaction.response.defer(thinking=True, ephemeral=True)
        _ = await update_private_status(interaction, "Searching for tags...")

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
