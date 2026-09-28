"""Cog for handling local file storage and retrieval operations.

This module keeps command handlers focused and delegates delivery logic to the
local delivery service and view classes.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import aiosqlite
import discord
from discord import Interaction, app_commands
from discord.ext import commands

from cogs.views.local_views import (
    CompressionConfirmationView,
    CompressionOptionView,
    FileInfoPaginationView,
)
from config import CATEGORY_MAP, MEME_DIR, PRIVATE_DIR
from core import is_owner_app
from core.discord_interaction_utils import (
    get_random_static_emoji,
    log_command_invocation,
)
from core.exceptions import FileTooLargeError
from core.services.delivery_service import IdentifierViewFactories, LocalDeliveryService

if TYPE_CHECKING:
    from core.models import FileRecord
    from main import FGPBot

logger = logging.getLogger("LocalCog")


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
            bot=bot,
            logger=logger,
            emoji_provider=self.get_random_emoji,
        )
        self._identifier_view_factories: IdentifierViewFactories = (
            IdentifierViewFactories(
                compression_option_factory=CompressionOptionView,
            )
        )
        logger.debug("Cog initialized")

    def get_random_emoji(self, guild: discord.Guild | None) -> str:
        """Retrieve a random static emoji from guild or bot fallback pool.

        :param discord.Guild | None guild: Guild context for emoji selection.
        :return str: Random emoji string.
        """
        return get_random_static_emoji(guild, self.bot.emojis)

    def _log_command(self, interaction: Interaction) -> None:
        """Log command invocation metadata.

        :param Interaction interaction: Interaction context.
        """
        log_command_invocation(logger, interaction)

    def format_file_info(self, file_record: FileRecord) -> discord.Embed:
        """Format file record information for display.

        :param FileRecord file_record: The file record to format.
        :return discord.Embed: Formatted file information.
        """
        return self.delivery.format_file_info(file_record)

    @app_commands.command(name="m", description="Send a meme")
    async def meme(self, interaction: Interaction, *, identifier: str = "") -> None:
        """Send a meme to the channel by identifier or random guild-scoped pick.

        :param Interaction interaction: The interaction context.
        :param str identifier: Optional file identifier.
        """
        self._log_command(interaction)
        if interaction.channel is None:
            _ = await interaction.response.send_message(
                "No channel available",
                ephemeral=True,
            )
            return

        _ = await interaction.response.defer(thinking=True, ephemeral=True)
        message = await interaction.followup.send(
            f"Searching for meme... {self.get_random_emoji(interaction.guild)}",
            wait=True,
            silent=True,
            ephemeral=True,
        )

        if identifier:
            await self.delivery.send_file_by_identifier(
                interaction,
                message,
                identifier,
                MEME,
                view_factories=self._identifier_view_factories,
            )
            return

        guild_id = self.delivery.get_guild_id(interaction)
        await self.delivery.send_random_file(
            interaction,
            message,
            guild_id,
            MEME,
            increment_send_count=True,
        )

    @app_commands.command(name="f", description="Send a NSFW")
    async def private(self, interaction: Interaction, *, identifier: str = "") -> None:
        """Send a private file by identifier or random guild-scoped pick.

        Includes channel type and NSFW checks.

        :param Interaction interaction: The interaction context.
        :param str identifier: Optional file identifier.
        """
        self._log_command(interaction)
        if interaction.channel is None or isinstance(
            interaction.channel,
            (discord.GroupChannel, discord.Thread),
        ):
            msg = f"You are not in channel {self.get_random_emoji(interaction.guild)}"
            _ = await interaction.response.send_message(msg, ephemeral=True)
            return

        if (
            not isinstance(interaction.channel, discord.DMChannel)
            and not interaction.channel.nsfw
        ):
            msg = (
                "You are not in an NSFW channel. "
                f"{self.get_random_emoji(interaction.guild)}"
            )
            _ = await interaction.response.send_message(msg, ephemeral=True)
            return

        _ = await interaction.response.defer(thinking=True, ephemeral=True)
        message = await interaction.followup.send(
            f"Searching for private... {self.get_random_emoji(interaction.guild)}",
            wait=True,
            silent=True,
            ephemeral=True,
        )

        if identifier:
            await self.delivery.send_file_by_identifier(
                interaction,
                message,
                identifier,
                PRIVATE,
                view_factories=self._identifier_view_factories,
            )
            return

        guild_id = self.delivery.get_guild_id(interaction)
        await self.delivery.send_random_file(
            interaction,
            message,
            guild_id,
            PRIVATE,
            increment_send_count=True,
        )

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
        self._log_command(interaction)

        if interaction.user.id != self.bot.owner_id:
            _ = await interaction.response.send_message(
                "You are not in the whitelist",
                ephemeral=True,
            )
            return

        _ = await interaction.response.defer(thinking=True, ephemeral=True)
        file_record: FileRecord | None = None
        message = None

        try:
            message = await interaction.followup.send(
                "Downloading file...", wait=True, ephemeral=True
            )
            file_record = await self.bot.file_manager.download_file(file, category)

            existing = await self.bot.file_manager.get_file_record_by_hash(
                file_record.file_hash,
            )
            if existing:
                await interaction.followup.send(
                    "File already exists in database!\n"
                    + self.delivery.format_record_display(existing),
                )
                return

            description = (
                f"Downloaded {file.filename}\n"
                f"Size: {self.delivery.human_readable_size(file_record.file_size)}"
            )
            message = await message.edit(content=description)

            await self.delivery.add_file_flow(
                interaction,
                message,
                file_record,
                compression_confirmation_factory=CompressionConfirmationView,
            )
        except FileTooLargeError:
            if message is not None:
                _ = await message.edit(
                    content="Upload exceeds the 100 MiB input limit."
                )
        except ValueError:
            fail_message = f"Invalid category {category}"
            if not message:
                await interaction.followup.send(fail_message)
                return
            _ = await message.edit(content=fail_message)
        except (OSError, RuntimeError, aiosqlite.Error, discord.HTTPException):
            logger.exception("File add failed")
            fail_message = "Failed to add file. See the bot log for details."
            if not message:
                await interaction.followup.send(fail_message)
                return
            _ = await message.edit(content=fail_message)
        finally:
            if file_record is not None:
                await self.bot.file_manager.discard_pending_file(file_record)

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
        self._log_command(interaction)
        if interaction.user.id != self.bot.owner_id:
            _ = await interaction.response.send_message(
                "You are not in the whitelist",
                ephemeral=True,
            )
            return

        _ = await interaction.response.defer(thinking=True, ephemeral=True)
        file_record = await self.bot.file_manager.get_file_record_by_hash(file_hash)
        if not file_record:
            await interaction.followup.send(
                f"File with hash `{file_hash}` not found in database.",
                ephemeral=True,
            )
            return

        description = (
            f"Found file: {file_record.file_path.name} "
            f"{self.get_random_emoji(interaction.guild)}"
        )
        message = await interaction.followup.send(
            description,
            wait=True,
            ephemeral=True,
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

            _ = await self.delivery.edit_message(message, content=response_message)
        except (OSError, RuntimeError, aiosqlite.Error, discord.HTTPException):
            logger.exception("Failed to remove file")
            _ = await self.delivery.edit_message(
                message,
                content="Failed to remove file. See the bot log for details.",
            )

    @app_commands.command(name="i", description="Show database info or file details")
    @is_owner_app()
    async def info(self, interaction: Interaction, identifier: str) -> None:
        """Show detailed file information for one or many matching records.

        :param Interaction interaction: The interaction context.
        :param str identifier: File identifier to search for.
        """
        _ = await interaction.response.defer(thinking=True, ephemeral=True)
        message = await interaction.followup.send(
            f"Searching for file: {identifier}",
            wait=True,
            ephemeral=True,
        )

        records = await self.bot.file_manager.find_files(identifier)
        if not records:
            _ = await self.delivery.edit_message(
                message,
                content=f"File `{identifier}` not found.",
            )
            return

        if len(records) == 1:
            _ = await self.delivery.edit_message(
                message,
                embed=self.format_file_info(records[0]),
            )
            return

        view = FileInfoPaginationView(records, self, timeout=120)
        embed = view.get_current_embed(interaction)
        _ = await self.delivery.edit_message(message=message, embed=embed, view=view)

    @app_commands.command(name="u", description="Update file_manager")
    @is_owner_app()
    async def update(self, interaction: Interaction) -> None:
        """Update file manager by scanning for new and stale files."""
        self._log_command(interaction)
        _ = await interaction.response.defer(thinking=True, ephemeral=True)
        await self.bot.file_manager.load_all_files()
        await interaction.followup.send("Updated file_manager")


async def setup(bot: FGPBot) -> None:
    """Add the LocalCog to the bot.

    :param FGPBot bot: Bot instance to register the cog on.
    """
    await bot.add_cog(LocalCog(bot))
