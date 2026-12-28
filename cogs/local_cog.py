"""Cog for handling local file storage and retrieval operations.

This module keeps command handlers focused and delegates delivery logic to the
local delivery service and view classes.
"""

from __future__ import annotations

import asyncio
import logging
from functools import partial
from typing import TYPE_CHECKING, override

import aiosqlite
import discord
from discord import Interaction, app_commands
from discord.ext import commands

from cogs.views.decision import DecisionView
from cogs.views.local_views import FileInfoPaginationView
from config import CATEGORY_MAP, MEME_DIR, PRIVATE_DIR
from core import is_owner_app
from core.diagnostics import log_operation_error
from core.discord_interaction_utils import (
    NO_MENTIONS,
    defer_private,
    edit_private_response,
    get_random_static_emoji,
    log_command_invocation,
    nsfw_context_error,
    try_private_status,
)
from core.exceptions import (
    MEDIA_FAILURE_TEXT,
    FileTooLargeError,
    InvalidCategoryError,
    MediaError,
    MediaFailure,
)
from core.services.delivery_service import LocalDeliveryService
from utils.media.limits import MEDIA_PREPARATION_DEADLINE
from utils.task_utils import cancel_owned_tasks

if TYPE_CHECKING:
    from core.models import FileRecord
    from main import FGPBot

logger = logging.getLogger("LocalCog")
_MAX_ACTIVE_CHOICES = 8


MEME = CATEGORY_MAP.get(MEME_DIR, "meme")
"""Category name for memes."""
PRIVATE = CATEGORY_MAP.get(PRIVATE_DIR, "private")
"""Category name for private content."""


class LocalCog(commands.Cog):
    """Cog for managing and serving locally stored content."""

    def __init__(self, bot: FGPBot) -> None:
        """Initialize the LocalCog with bot instance and dependencies.

        :param FGPBot bot: The bot instance.
        """
        self.bot: FGPBot = bot
        self.delivery: LocalDeliveryService = LocalDeliveryService(
            get_file_manager=lambda: bot.file_manager,
            logger=logger,
            emoji_provider=self.get_random_emoji,
        )
        self._upload_task: asyncio.Task[object] | None = None
        self._active_deliveries: set[asyncio.Task[object]] = set()
        self._active_choices: set[int] = set()

    @override
    async def cog_unload(self) -> None:
        """Wait for owned upload publication or staging cleanup to settle."""
        tasks = set(self._active_deliveries)
        if self._upload_task is not None:
            tasks.add(self._upload_task)
        await cancel_owned_tasks(tasks)

    def get_random_emoji(self, guild: discord.Guild | None) -> str:
        """Retrieve a random static emoji from guild or bot fallback pool.

        :param discord.Guild | None guild: Guild context for emoji selection.
        :return str: Random emoji string.
        """
        return get_random_static_emoji(guild, self.bot.emojis)

    def format_file_info(self, file_record: FileRecord) -> discord.Embed:
        """Format file record information for display.

        :param FileRecord file_record: The file record to format.
        :return discord.Embed: Formatted file information.
        """
        return self.delivery.format_file_info(file_record)

    @app_commands.command(name="m", description="Send a meme")
    @app_commands.allowed_installs(guilds=True, users=False)
    @app_commands.allowed_contexts(guilds=True, dms=True, private_channels=False)
    async def meme(self, interaction: Interaction, *, identifier: str = "") -> None:
        """Send a meme to the channel by identifier or random guild-scoped pick.

        :param Interaction interaction: The interaction context.
        :param str identifier: Optional file identifier.
        """
        log_command_invocation(logger, interaction)
        if interaction.channel is None:
            _ = await interaction.response.send_message(
                "No channel available",
                ephemeral=True,
                allowed_mentions=NO_MENTIONS,
            )
            return

        await self._deliver_local(interaction, identifier, MEME)

    @app_commands.command(name="f", description="Send NSFW media", nsfw=True)
    @app_commands.allowed_installs(guilds=True, users=False)
    @app_commands.allowed_contexts(guilds=True, dms=True, private_channels=False)
    async def private(self, interaction: Interaction, *, identifier: str = "") -> None:
        """Send a private file by identifier or random guild-scoped pick.

        Includes channel type and NSFW checks.

        :param Interaction interaction: The interaction context.
        :param str identifier: Optional file identifier.
        """
        log_command_invocation(logger, interaction)
        error = nsfw_context_error(interaction)
        if error is not None:
            _ = await interaction.response.send_message(
                f"{error} {self.get_random_emoji(interaction.guild)}",
                ephemeral=True,
                allowed_mentions=NO_MENTIONS,
            )
            return

        await self._deliver_local(interaction, identifier, PRIVATE)

    async def _deliver_local(
        self, interaction: Interaction, identifier: str, category: str
    ) -> None:
        """Own local delivery work and limit simultaneous identifier decisions."""
        actor_id = interaction.user.id
        if identifier and (
            actor_id in self._active_choices
            or len(self._active_choices) >= _MAX_ACTIVE_CHOICES
        ):
            _ = await interaction.response.send_message(
                "File requests are busy. Please try again shortly.",
                ephemeral=True,
                allowed_mentions=NO_MENTIONS,
            )
            return

        task = asyncio.current_task()
        if task is None:
            msg = "Local delivery requires a running task"
            raise RuntimeError(msg)
        self._active_deliveries.add(task)
        if identifier:
            self._active_choices.add(actor_id)
        try:
            await defer_private(interaction)
            async with asyncio.timeout(MEDIA_PREPARATION_DEADLINE):
                await self._select_local_file(interaction, identifier, category)
        except TimeoutError:
            await try_private_status(interaction, "The media request timed out.")
        finally:
            self._active_deliveries.discard(task)
            if identifier:
                self._active_choices.discard(actor_id)

    async def _select_local_file(
        self, interaction: Interaction, identifier: str, category: str
    ) -> None:
        """Refresh the panel if possible, then start the selected delivery flow."""
        await self.delivery.try_status(interaction, f"Searching for {category}...")
        if identifier:
            await self.delivery.send_file_by_identifier(
                interaction, identifier, category, view_factory=DecisionView
            )
        else:
            await self.delivery.send_random_file(interaction, category)

    @app_commands.command(name="a", description="Add a file")
    @is_owner_app()
    async def add_file(
        self,
        interaction: Interaction,
        *,
        file: discord.Attachment,
        category: str,
    ) -> None:
        """Add new file to database with duplicate and compression handling.

        :param Interaction interaction: The interaction context.
        :param discord.Attachment file: The attachment to add.
        :param str category: Category key.
        """
        log_command_invocation(logger, interaction)

        if interaction.user.id != self.bot.owner_id:
            _ = await interaction.response.send_message(
                "You are not in the whitelist",
                ephemeral=True,
                allowed_mentions=NO_MENTIONS,
            )
            return

        if self._upload_task is not None:
            _ = await interaction.response.send_message(
                "An upload is already in progress.",
                ephemeral=True,
                allowed_mentions=NO_MENTIONS,
            )
            return
        self._upload_task = asyncio.current_task()
        try:
            await defer_private(interaction)
            await try_private_status(
                interaction, "Downloading file...", require_active=True
            )
            async with asyncio.timeout(MEDIA_PREPARATION_DEADLINE):
                await self._add_downloaded_file(interaction, file, category)
        except InvalidCategoryError:
            await try_private_status(interaction, f"Invalid category {category}")
        except FileTooLargeError:
            await try_private_status(
                interaction, "Upload exceeds the 100 MiB input limit."
            )
        except MediaError as error:
            await try_private_status(interaction, MEDIA_FAILURE_TEXT[error.reason])
        except TimeoutError:
            await try_private_status(interaction, "The upload operation timed out.")
        except aiosqlite.Error as error:
            log_operation_error(logger, "/a database write", error, unexpected=False)
            await try_private_status(
                interaction, MEDIA_FAILURE_TEXT[MediaFailure.DATABASE_ERROR]
            )
        except (OSError, discord.HTTPException) as error:
            log_operation_error(logger, "/a upload", error, unexpected=False)
            await try_private_status(
                interaction, MEDIA_FAILURE_TEXT[MediaFailure.STORAGE_ERROR]
            )
        finally:
            self._upload_task = None

    async def _add_downloaded_file(
        self,
        interaction: Interaction,
        attachment: discord.Attachment,
        category: str,
    ) -> None:
        """Own the staged upload until publication or cancellation."""
        record = await self.bot.file_manager.download_file(attachment, category)
        try:
            existing = await self.bot.file_manager.get_file_record_by_hash(
                record.file_hash
            )
            if existing is not None:
                await edit_private_response(
                    interaction,
                    content="File already exists in database!\n"
                    + self.delivery.format_record_display(existing),
                    view=None,
                )
                return
            size = self.delivery.human_readable_size(record.file_size)
            await self.delivery.try_status(
                interaction,
                f"Downloaded {attachment.filename}\nSize: {size}",
            )
            await self.delivery.add_file_flow(
                interaction,
                record,
                view_factory=partial(DecisionView, compress_label="Compress"),
            )
        finally:
            await self.bot.file_manager.discard_pending_file(record)

    @app_commands.command(name="r", description="Remove a file by hash (owner only)")
    @is_owner_app()
    async def remove_file(
        self,
        interaction: Interaction,
        file_hash: str,
        delete_from_disk: bool = False,  # noqa: FBT001, FBT002
    ) -> None:
        """Remove a file from database and optionally from disk.

        :param Interaction interaction: The interaction context.
        :param str file_hash: Hash of the file to remove.
        :param bool delete_from_disk: Whether to remove file(s) from disk too.
        """
        log_command_invocation(logger, interaction)
        if interaction.user.id != self.bot.owner_id:
            _ = await interaction.response.send_message(
                "You are not in the whitelist",
                ephemeral=True,
                allowed_mentions=NO_MENTIONS,
            )
            return

        await defer_private(interaction)
        await try_private_status(
            interaction, "Looking up the file...", require_active=True
        )
        file_record = await self.bot.file_manager.get_file_record_by_hash(file_hash)
        if file_record is None:
            await self.delivery.try_status(
                interaction, f"File with hash `{file_hash}` not found in database."
            )
            return

        await self.delivery.try_status(
            interaction,
            f"Found file: {file_record.file_path.name}",
            require_active=True,
        )
        try:
            if delete_from_disk:
                await self.bot.file_manager.delete_file_record(file_record)
                response_message = f"Removed file `{file_hash}` and its stored copies."
            else:
                deleted = await self.bot.file_manager.delete_file_metadata(file_record)
                response_message = (
                    f"Removed file record for `{file_hash}` from database."
                    if deleted
                    else f"File record `{file_hash}` was already removed."
                )
                response_message += (
                    f"\nOriginal file: `{file_record.file_path}`"
                    f"\nConverted file: `{file_record.converted_path}`"
                )

        except (OSError, RuntimeError, aiosqlite.Error) as error:
            log_operation_error(logger, "/r removal", error, unexpected=False)
            response_message = "Failed to remove file. See the bot log for details."
        await self.delivery.try_status(interaction, response_message)

    @app_commands.command(name="i", description="Show database info or file details")
    @is_owner_app()
    async def info(self, interaction: Interaction, identifier: str) -> None:
        """Show detailed file information for one or many matching records.

        :param Interaction interaction: The interaction context.
        :param str identifier: File identifier to search for.
        """
        await defer_private(interaction)
        await try_private_status(
            interaction, f"Searching for file: {identifier}", require_active=True
        )

        records = await self.bot.file_manager.find_files(identifier)
        if not records:
            await self.delivery.edit_status(
                interaction,
                content=f"File `{identifier}` not found.",
            )
            return

        if len(records) == 1:
            await self.delivery.edit_status(
                interaction,
                content=None,
                embed=self.format_file_info(records[0]),
            )
            return

        view = FileInfoPaginationView(records, self, timeout=120)
        embed = view.get_current_embed(interaction)
        await edit_private_response(interaction, content=None, embed=embed, view=view)

    @app_commands.command(name="u", description="Update file_manager")
    @is_owner_app()
    async def update(self, interaction: Interaction) -> None:
        """Update file manager by scanning for new and stale files."""
        log_command_invocation(logger, interaction)
        await defer_private(interaction)
        await try_private_status(
            interaction, "Scanning the media library...", require_active=True
        )
        await self.bot.file_manager.load_all_files()
        await try_private_status(interaction, "Updated file_manager")


async def setup(bot: FGPBot) -> None:
    """Add the LocalCog to the bot.

    :param FGPBot bot: Bot instance to register the cog on.
    """
    await bot.add_cog(LocalCog(bot))
