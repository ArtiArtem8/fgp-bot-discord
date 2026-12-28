"""Discord commands for searching media and tags."""

from __future__ import annotations

import asyncio
import contextlib
import io
import logging
from hashlib import sha256
from typing import TYPE_CHECKING, Literal, override

import aiohttp
import discord
from discord import Interaction, app_commands
from discord.ext import commands

from cogs.views.api_views import TagSearchView, post_info_embed
from cogs.views.decision import DecisionView
from core.api_client import ContentParams
from core.api_compressor import ApiCompressor, PreparedAttachment
from core.diagnostics import log_operation_error
from core.discord_interaction_utils import (
    NO_MENTIONS,
    defer_private,
    delivery_limit,
    edit_private_response,
    get_random_static_emoji,
    log_command_invocation,
    nsfw_context_error,
    run_with_expiry_notice,
    send_public_media,
    try_private_status,
)
from core.exceptions import (
    MEDIA_FAILURE_TEXT,
    APIError,
    FileTooLargeError,
    MediaError,
    MediaFailure,
)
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
from utils.media.formats import MEDIA_SUFFIXES
from utils.media.limits import MEDIA_PREPARATION_DEADLINE
from utils.task_utils import cancel_owned_tasks

if TYPE_CHECKING:
    from pathlib import Path

    from core.models import MediaContent
    from main import FGPBot

logger = logging.getLogger(__name__)
_MAX_REQUESTS = 4
_MAX_CANDIDATES = 3


class ApiCog(commands.Cog):
    """Search for media and deliver it from a private interaction."""

    def __init__(self, bot: FGPBot) -> None:
        """Bind the Discord bot and process-local request state."""
        self.bot: FGPBot = bot
        self._compressor: ApiCompressor = ApiCompressor()
        self._active_users: dict[int, asyncio.Task[object]] = {}
        self._recent_media: RecentMedia = RecentMedia()
        self._post_info_menu: app_commands.ContextMenu = app_commands.ContextMenu(
            name="Post Info",
            callback=self.post_info,
            nsfw=True,
            allowed_contexts=app_commands.AppCommandContext(
                guild=True, dm_channel=True, private_channel=False
            ),
        )

    @override
    async def cog_load(self) -> None:
        """Register the message command when Discord loads the cog."""
        self.bot.tree.add_command(self._post_info_menu)

    @override
    async def cog_unload(self) -> None:
        """Remove this cog's menu and drain requests before the API client closes."""
        tree = self.bot.tree
        menu = self._post_info_menu
        if tree.get_command(menu.name, type=menu.type) is menu:
            _ = tree.remove_command(menu.name, type=menu.type)
        await cancel_owned_tasks(self._active_users.values())

    def _with_emoji(self, interaction: Interaction, content: str) -> str:
        """Put a random static emoji beside the status, above details and links."""
        first, newline, details = content.partition("\n")
        emoji = get_random_static_emoji(interaction.guild, self.bot.emojis)
        return f"{first} {emoji}{newline}{details}"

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

    @app_commands.command(
        name="e", description="Get a picture with advanced filtering", nsfw=True
    )
    @app_commands.allowed_installs(guilds=True, users=False)
    @app_commands.allowed_contexts(guilds=True, dms=True, private_channels=False)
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
            await defer_private(interaction)
            params = ContentParams(
                tags=tags.split(),
                rating=rating,
                file_type=file_type,
                sort_order=sort_order,
                date_range=date_range,
                max_filesize_mb=max_filesize_mb,
            )
            await self._run_request(interaction, params)
        except (discord.HTTPException, aiohttp.ClientError, OSError) as error:
            log_operation_error(logger, "/e interaction", error, unexpected=False)
        finally:
            del self._active_users[user_id]

    async def _run_request(
        self, interaction: Interaction, params: ContentParams
    ) -> None:
        """Drive the private panel within one fixed request deadline."""
        try:
            async with asyncio.timeout(
                MEDIA_PREPARATION_DEADLINE
            ) as preparation_deadline:
                await self._status(interaction, "Searching for posts...")
                posts = await self.bot.api_client.get_content(content_params=params)
                if not posts:
                    await self._status(interaction, "No downloadable posts found")
                    return
                await self._deliver_random_post(
                    interaction, posts, preparation_deadline
                )
        except MediaError as error:
            logger.warning("/e request ended (%s)", error.reason.value)
            if error.reason is not MediaFailure.INTERACTION_EXPIRED:
                await self._status(interaction, MEDIA_FAILURE_TEXT[error.reason])
        except TimeoutError:
            await self._status(interaction, "The media request timed out.")
        except (APIError, aiohttp.ClientError) as error:
            log_operation_error(logger, "/e media request", error, unexpected=False)
            text = (
                "API Error occurred, try again later"
                if isinstance(error, APIError)
                else "Connection Error, try again later"
            )
            await self._status(interaction, text)
        except OSError as error:
            log_operation_error(logger, "/e media storage", error, unexpected=False)
            await self._status(
                interaction, MEDIA_FAILURE_TEXT[MediaFailure.STORAGE_ERROR]
            )

    async def _status(self, interaction: Interaction, content: str) -> None:
        """Update the private panel while it remains available."""
        await try_private_status(interaction, self._with_emoji(interaction, content))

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
        attempts = 0
        while attempts < _MAX_CANDIDATES:
            key = self._recent_media.reserve_random(channel_id, remaining, owner)
            if key is None:
                break
            attempts += 1
            post = remaining.pop(key)
            can_retry = attempts < _MAX_CANDIDATES and any(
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
                await self._status(interaction, "Sending media...")
                # Keep the upload deadline distinct from the preparation deadline.
                preparation_deadline.reschedule(None)
                message = await self._upload_candidate(
                    interaction, result, post, channel_id=channel_id, owner=owner
                )
                self._recent_media.confirm(
                    channel_id,
                    key,
                    owner,
                    message_id=message.id,
                    post_id=post.content_id,
                )
                logger.info(
                    "/e delivered post %d as message %d", post.content_id, message.id
                )
                await self._show_success(interaction, post, result)
                return
            finally:
                self._recent_media.release(channel_id, key, owner)

        if any(self._recent_media.is_uncertain(channel_id, key) for key in remaining):
            text = MEDIA_FAILURE_TEXT[MediaFailure.DELIVERY_UNKNOWN]
        elif attempts:
            text = "No more available results within this request."
        elif any(self._recent_media.is_reserved(channel_id, key) for key in remaining):
            text = (
                "Other requests are preparing the remaining results. Try again shortly."
            )
        else:
            text = "All returned files were already sent here. Try different tags."
        await self._status(interaction, text)

    async def _upload_candidate(
        self,
        interaction: Interaction,
        result: PreparedAttachment,
        post: MediaContent,
        *,
        channel_id: int,
        owner: object,
    ) -> discord.Message:
        """Send one candidate and block a repeat if the result is unknown."""
        size = len(result.data)
        limit = delivery_limit(interaction)
        if size > limit:
            logger.warning(
                "/e post %d exceeds upload limit (%s, %d of %d bytes)",
                post.content_id,
                result.suffix,
                size,
                limit,
            )
            raise MediaError(MediaFailure.SIZE_LIMIT_EXCEEDED)
        digest = sha256(result.data).hexdigest()
        try:
            with (
                io.BytesIO(result.data) as stream,
                contextlib.closing(
                    discord.File(stream, filename=f"{digest}{result.suffix}")
                ) as attachment,
            ):
                return await send_public_media(interaction, attachment, nsfw=True)
        except asyncio.CancelledError:
            self._recent_media.mark_uncertain(channel_id, post.file.hash, owner)
            logger.warning("/e upload cancelled for post %d", post.content_id)
            raise
        except MediaError as error:
            if error.reason is MediaFailure.DELIVERY_UNKNOWN:
                self._recent_media.mark_uncertain(channel_id, post.file.hash, owner)
            log_operation_error(
                logger,
                f"/e upload post {post.content_id} ({result.suffix}, {size} B)",
                error,
                unexpected=False,
            )
            raise

    async def _prepare_post(
        self, interaction: Interaction, post: MediaContent, *, can_retry: bool
    ) -> PreparedAttachment | Literal[MediaChoice.ANOTHER] | None:
        """Download and prepare one candidate, staging large files for decisions."""
        await self._status(interaction, "Downloading media...")
        try:
            data = await run_with_expiry_notice(
                interaction, self.bot.api_client.download_file(post.file.url)
            )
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
            return PreparedAttachment(
                data, suffix if suffix in MEDIA_SUFFIXES else ".bin"
            )
        sizes = f"{len(data) / 2**20:.1f} MiB, limit {limit / 2**20:.1f} MiB"
        await self._status(interaction, f"Compressing media... ({sizes})")
        async with self._compressor.staged_source(data, suffix) as source:
            del data
            result = await self._prepare_candidate(
                interaction, source, can_retry=can_retry
            )
            if result is MediaChoice.MP4:
                await self._status(interaction, "Preparing an MP4...")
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
    ) -> PreparedAttachment | Literal[MediaChoice.ANOTHER, MediaChoice.MP4] | None:
        """Turn preparation outcomes into applicable private actions."""
        can_convert = False
        limit = delivery_limit(interaction)
        try:
            return await run_with_expiry_notice(
                interaction,
                self._compressor.prepare_file(
                    source, target_size=limit, gif_to_mp4=gif_to_mp4
                ),
            )
        except FileTooLargeError as error:
            original_size = (
                error.original_size
                if error.original_size is not None
                else error.size_bytes
            )
            text = (
                "The file is still too large after compression. "
                f"Original {original_size / 2**20:.1f} MiB, "
                f"best {error.size_bytes / 2**20:.1f} MiB, "
                f"limit {error.max_size / 2**20:.1f} MiB."
            )
            can_convert = source.suffix == ".gif" and not gif_to_mp4
        except PreparationError as error:
            log_operation_error(
                logger,
                f"/e prepare {source.suffix} (limit {limit} bytes)",
                error,
                unexpected=False,
            )
            if error.reason is PreparationFailure.ENCODER_UNAVAILABLE:
                raise MediaError(PreparationFailure.ENCODER_UNAVAILABLE) from error
            text = MEDIA_FAILURE_TEXT[error.reason]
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
        """Wait for a finite one-shot decision outside the encoder slot."""
        choices: list[MediaChoice] = []
        if can_retry:
            choices.append(MediaChoice.ANOTHER)
        if can_convert:
            choices.append(MediaChoice.MP4)
            content += "\nMP4 can lose transparency and may play without looping."
        if not choices:
            await self._status(interaction, content)
            return None
        view = DecisionView(interaction.user.id, *choices, MediaChoice.CANCEL)
        try:
            await edit_private_response(
                interaction, content=self._with_emoji(interaction, content), view=view
            )
            _ = await view.wait()
        except MediaError as error:
            if error.reason is MediaFailure.INTERACTION_EXPIRED and can_retry:
                return MediaChoice.ANOTHER
            raise
        finally:
            view.stop()
        if view.choice is None:
            await self._status(interaction, "The media decision expired.")
        elif view.choice is MediaChoice.CANCEL:
            await self._status(interaction, "The operation was cancelled.")
        return view.choice

    async def _show_success(
        self, interaction: Interaction, post: MediaContent, result: PreparedAttachment
    ) -> None:
        """Link only the confirmed post from the private panel."""
        text = "Media sent successfully."
        if result.original_size is not None:
            original = result.original_size / 2**20
            final = len(result.data) / 2**20
            text += f"\n{original:.1f} MiB → {final:.1f} MiB"
        url = self.bot.api_client.canonical_post_url(post.content_id)
        if url is not None:
            text += f"\n-# [Original post](<{url}>)"
        await self._status(interaction, text)

    @app_commands.command(name="t", description="Search tags", nsfw=True)
    @app_commands.allowed_contexts(guilds=True, dms=True, private_channels=False)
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

        await defer_private(interaction)
        await try_private_status(
            interaction,
            self._with_emoji(interaction, "Searching for tags..."),
            require_active=True,
        )

        view = TagSearchView(
            api_client=self.bot.api_client,
            query=search,
            category=category,
            owner_id=interaction.user.id,
        )
        # Initial display
        await view.update_display(interaction)

    def _known_post(
        self, interaction: Interaction, message: discord.Message
    ) -> int | None:
        """Trust only a bot-authored message visible in the invoking channel."""
        bot_user = self.bot.user
        if (
            bot_user is None
            or message.author.id != bot_user.id
            or message.channel.id != interaction.channel_id
        ):
            return None
        if interaction.guild_id is not None and not (
            interaction.permissions.view_channel
            and interaction.permissions.read_message_history
        ):
            return None
        return self._recent_media.post_for_message(message.channel.id, message.id)

    async def post_info(
        self, interaction: Interaction, message: discord.Message
    ) -> None:
        """Open current metadata privately for a confirmed /e receipt."""
        log_command_invocation(logger, interaction)
        if not await self._validate_context(interaction):
            return
        post_id = self._known_post(interaction, message)
        if post_id is None:
            _ = await interaction.response.send_message(
                "No recent source post is known for this message.",
                ephemeral=True,
                allowed_mentions=NO_MENTIONS,
            )
            return

        await defer_private(interaction)
        try:
            post = await self.bot.api_client.get_post_details(post_id)
        except (APIError, aiohttp.ClientError, TimeoutError) as error:
            log_operation_error(
                logger, f"Post Info lookup for post {post_id}", error, unexpected=False
            )
            await self._status(
                interaction, "Post information is temporarily unavailable."
            )
            return
        if post is None:
            await self._status(interaction, "The source post is unavailable.")
            return
        if (error := nsfw_context_error(interaction)) is not None:
            await self._status(interaction, error)
            return
        url = self.bot.api_client.canonical_post_url(post_id)
        await edit_private_response(interaction, embed=post_info_embed(post, url))


async def setup(bot: FGPBot) -> None:
    """Add the ApiCog to the bot.

    It relies on the bot's api_client

    :param FGPBot bot: The bot instance to add the cog to.
    """
    await bot.add_cog(ApiCog(bot))
