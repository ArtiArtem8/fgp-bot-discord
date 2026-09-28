"""Service layer for local file delivery workflows.

This module contains business logic previously embedded in the local cog:
file selection, size handling, compression orchestration, and message updates.
"""

import asyncio
import contextlib
import datetime
import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Literal, Protocol, TypedDict
from weakref import WeakValueDictionary

import aiosqlite
import discord
from discord import Interaction, WebhookMessage, ui
from discord.utils import format_dt

from config import MAX_FILE_SIZE
from core.models import FileRecord
from utils import get_file_size

COMPRESSIBLE_SUFFIXES: frozenset[str] = frozenset(
    {
        ".jpg",
        ".jpeg",
        ".png",
        ".gif",
        ".mp4",
        ".avi",
        ".mov",
        ".mkv",
        ".webm",
    },
)


class Unset(Enum):
    """Distinguish omitted edit values from explicitly cleared fields."""

    VALUE = "unset"


UNSET = Unset.VALUE


class MessageEdit(TypedDict, total=False):
    """Only the message fields explicitly requested by the caller."""

    content: str | None
    view: ui.View | None
    embed: discord.Embed | None


# Delivery depends only on this conversion persistence operation.
# pylint: disable-next=too-few-public-methods
class FileDatabaseProtocol(Protocol):
    """Database contract required by local delivery workflows."""

    async def update_converted_file(
        self,
        file_hash: str,
        converted_path: Path,
        converted_hash: str,
        converted_size: int,
    ) -> FileRecord | None:
        """Persist converted file metadata and return updated record."""
        ...


class FileManagerProtocol(Protocol):
    """File manager contract required by local delivery workflows."""

    @property
    def db(self) -> FileDatabaseProtocol:
        """Database adapter used for conversion metadata updates."""
        ...

    async def fetch_unsent_file(
        self,
        guild_id: str,
        category: str,
    ) -> FileRecord | None:
        """Return unsent file for guild and category if available."""
        ...

    async def find_file(self, file_id: str, category: str) -> FileRecord | None:
        """Find one file by identifier and category."""
        ...

    async def increment_send_count(self, file_hash: str, guild_id: str) -> None:
        """Increment send count for a file in a guild."""
        ...

    async def compress_file(
        self,
        record: FileRecord,
        target_size: int = MAX_FILE_SIZE,
    ) -> FileRecord | None:
        """Compress file to target size, returning compressed record metadata."""
        ...

    async def add_file_to_db(self, file_record: FileRecord) -> FileRecord | None:
        """Insert a file record after validation."""
        ...

    async def delete_file_record(self, file_record: FileRecord) -> None:
        """Delete file metadata and related files."""
        ...

    async def discard_pending_file(self, file_record: FileRecord) -> None:
        """Remove only unpersisted upload files, retaining existing duplicates."""
        ...


class LocalDeliveryBotProtocol(Protocol):
    """Bot contract used by the local delivery service."""

    @property
    def file_manager(self) -> FileManagerProtocol:
        """Access the file manager service."""
        ...

    @property
    def emojis(self) -> Sequence[discord.Emoji]:
        """Access bot-level fallback emojis."""
        ...


class CompressionDecisionViewProtocol(Protocol):
    """Common contract for local delivery interactive views."""

    @property
    def choice(self) -> bool | Literal["compress", "send"] | None:
        """Current user selection state."""
        ...

    async def wait(self) -> bool:
        """Wait for user selection or timeout."""
        ...


type CompressionOptionFactory = Callable[
    [float, FileRecord],
    CompressionDecisionViewProtocol,
]
type SendingConfirmationFactory = Callable[[float], CompressionDecisionViewProtocol]
type CompressionConfirmationFactory = Callable[
    [FileRecord, float],
    CompressionDecisionViewProtocol,
]
type EmojiProvider = Callable[[discord.Guild | None], str]


@dataclass(frozen=True, slots=True)
class IdentifierViewFactories:
    """View factory bundle for oversized identifier-based delivery flows."""

    compression_option_factory: CompressionOptionFactory
    sending_confirmation_factory: SendingConfirmationFactory


class LocalDeliveryService:
    """Application service encapsulating local delivery and compression flows."""

    def __init__(
        self,
        bot: LocalDeliveryBotProtocol,
        logger: logging.Logger,
        emoji_provider: EmojiProvider,
    ) -> None:
        """Initialize service dependencies.

        :param LocalDeliveryBotProtocol bot: Bot dependency with file manager access.
        :param logging.Logger logger: Logger for operational diagnostics.
        :param EmojiProvider emoji_provider: Function for selecting random emoji text.
        """
        self.bot: LocalDeliveryBotProtocol = bot
        self.logger: logging.Logger = logger
        self._emoji_provider: EmojiProvider = emoji_provider
        self._delivery_locks: WeakValueDictionary[tuple[str, str], asyncio.Lock] = (
            WeakValueDictionary()
        )
        self._pending_usage: dict[tuple[str, str], str] = {}

    @staticmethod
    def get_guild_id(interaction: Interaction) -> str:
        """Generate stable guild identifier for usage tracking.

        :param Interaction interaction: The interaction context.
        :return str: Guild ID or synthetic user-scoped ID for DMs.
        """
        return (
            str(interaction.guild_id)
            if interaction.guild_id
            else f"user_{interaction.user.id}"
        )

    @staticmethod
    def human_readable_size(size: float) -> str:
        """Convert byte count to a human-readable string.

        :param float size: Size in bytes.
        :return str: Human-readable representation.
        """
        unit_size = 1024.0
        for unit in ("B", "KB", "MB", "GB", "TB", "PB"):
            if size < unit_size:
                return f"{size:.2f} {unit}"
            size /= unit_size
        return f"{size:.2f} EB"

    @staticmethod
    def is_file_record_within_size_limit(file: FileRecord) -> bool:
        """Check whether file can be delivered under configured limit.

        :param FileRecord file: File metadata to validate.
        :return bool: True when selected representation is within limit.
        """
        selected = LocalDeliveryService._select_delivery_path(file)
        return LocalDeliveryService._selected_file_size(file, selected) <= MAX_FILE_SIZE

    @staticmethod
    def _select_delivery_path(file: FileRecord) -> Path:
        """Select converted path when valid and beneficial, otherwise original path.

        :param FileRecord file: File metadata record.
        :return Path: Path that should be used for delivery.
        """
        if (
            file.converted_size
            and file.converted_hash
            and file.converted_path
            and file.converted_size <= MAX_FILE_SIZE < file.file_size
        ):
            return file.converted_path
        return file.file_path

    @staticmethod
    def _selected_file_hash(file: FileRecord, selected_path: Path) -> str:
        """Resolve hash matching selected delivery path.

        :param FileRecord file: Source file record.
        :param Path selected_path: Chosen path for sending.
        :return str: Hash corresponding to selected path.
        """
        if selected_path != file.file_path and file.converted_hash:
            return file.converted_hash
        return file.file_hash

    @staticmethod
    def _selected_file_size(file: FileRecord, selected_path: Path) -> int:
        """Resolve size matching selected delivery path.

        :param FileRecord file: Source file record.
        :param Path selected_path: Chosen path for sending.
        :return int: Size in bytes for selected representation.
        """
        if selected_path != file.file_path and file.converted_size:
            return file.converted_size
        return file.file_size

    @staticmethod
    def is_compressible_path(file_path: Path) -> bool:
        """Determine if file extension supports compression workflow.

        :param Path file_path: Path to evaluate.
        :return bool: True when extension is supported for compression.
        """
        return file_path.suffix.lower() in COMPRESSIBLE_SUFFIXES

    @classmethod
    def build_delivery_filename(cls, file: FileRecord, selected_path: Path) -> str:
        """Create deterministic filename for delivery.

        :param FileRecord file: Source file record.
        :param Path selected_path: Path being delivered.
        :return str: Generated filename (hash + lowercase suffix).
        """
        suffix = selected_path.suffix.lower()
        file_hash = cls._selected_file_hash(file, selected_path)
        return f"{file_hash}{suffix}"

    async def edit_message(
        self,
        message: WebhookMessage,
        *,
        content: str | Unset | None = UNSET,
        view: ui.View | Unset | None = UNSET,
        embed: discord.Embed | Unset | None = UNSET,
    ) -> WebhookMessage:
        """Edit status message while appending a random emoji marker.

        :param WebhookMessage message: Message to edit.
        :param content: Optional replacement content.
        :type content: str | None | object
        :param view: Optional replacement view.
        :type view: ui.View | None | object
        :param embed: Optional replacement embed.
        :type embed: discord.Embed | None | object
        :return WebhookMessage: Updated webhook message.
        """
        emoji = self._emoji_provider(message.guild)

        fields: MessageEdit = {}
        if not isinstance(content, Unset):
            fields["content"] = f"{content} {emoji}" if content else content
        if not isinstance(view, Unset):
            fields["view"] = view
        if not isinstance(embed, Unset):
            if embed is not None:
                embed = embed.copy()
                _ = embed.add_field(name=" ", value=emoji)
            fields["embed"] = embed
        return await message.edit(**fields)

    def format_record_display(self, file_record: FileRecord) -> str:
        """Format a text summary for a file record.

        :param FileRecord file_record: File metadata to render.
        :return str: Multi-line display summary.
        """
        message = (
            f"- Size: {self.human_readable_size(file_record.file_size)}\n"
            f"- Hash: `{file_record.file_hash}`\n"
            f"- Category: {file_record.category}\n"
        )

        if file_record.converted_size:
            size = self.human_readable_size(file_record.converted_size)
            message += (
                f"- Compressed size: {size}\n"
                f"- Compressed hash: `{file_record.converted_hash}`\n"
            )

        return message

    def format_file_info(self, file_record: FileRecord) -> discord.Embed:
        """Build embed for detailed file metadata.

        :param FileRecord file_record: File metadata to render.
        :return discord.Embed: Formatted file information embed.
        """
        embed = discord.Embed(
            title="File information",
            timestamp=file_record.created_at,
        )
        _ = embed.add_field(name="Hash", value=f"`{file_record.file_hash}`")
        _ = embed.add_field(name="Category", value=file_record.category)
        _ = embed.add_field(
            name="Size",
            value=self.human_readable_size(file_record.file_size),
        )
        _ = embed.add_field(
            name="Created at", value=format_dt(file_record.created_at, "R")
        )
        _ = embed.add_field(
            name="Converted Size",
            value=self.human_readable_size(file_record.converted_size)
            if file_record.converted_size
            else "Not converted",
        )
        _ = embed.add_field(
            name="Converted Hash",
            value=f"`{file_record.converted_hash}`"
            if file_record.converted_size
            else "Not converted",
        )

        original_path = file_record.file_path.as_posix()
        converted_path = (
            file_record.converted_path.as_posix()
            if file_record.converted_path
            else None
        )
        _ = embed.add_field(
            name="Paths",
            value=f"main=`{original_path}`, converted=`{converted_path}`",
            inline=False,
        )
        return embed

    async def _get_random_file(
        self,
        message: WebhookMessage,
        guild_id: str,
        content_type: str,
    ) -> tuple[FileRecord, Path] | None:
        """Fetch random file and resolve delivery path.

        :param WebhookMessage message: Message used for status updates.
        :param str guild_id: Guild identifier string.
        :param str content_type: Content category name.
        :return: File record and selected path when available.
        :rtype: tuple[FileRecord, Path] | None
        """
        try:
            file = await self.bot.file_manager.fetch_unsent_file(guild_id, content_type)
        except (OSError, RuntimeError, aiosqlite.Error):
            self.logger.exception("Failed to fetch %s file", content_type)
            _ = await self.edit_message(
                message,
                content=f"Files not available for {content_type}",
                view=None,
            )
            return None

        if not file:
            _ = await self.edit_message(
                message,
                content=f"No {content_type} available",
                view=None,
            )
            return None

        return (file, self._select_delivery_path(file))

    async def _get_file_by_identifier(
        self,
        message: WebhookMessage,
        identifier: str,
        content_type: str,
    ) -> tuple[FileRecord, Path] | None:
        """Find file by identifier and resolve delivery path.

        :param WebhookMessage message: Message used for status updates.
        :param str identifier: File identifier string.
        :param str content_type: Content category name.
        :return: File record and selected path when found.
        :rtype: tuple[FileRecord, Path] | None
        """
        file = await self.bot.file_manager.find_file(identifier, content_type)
        if not file:
            _ = await self.edit_message(
                message,
                content="Invalid file identifier",
                view=None,
            )
            return None
        return (file, self._select_delivery_path(file))

    async def send_file(
        self,
        interaction: Interaction,
        message: WebhookMessage,
        file_path: Path | None,
        file_name: str | None = None,
        *,
        notify_success: bool = True,
    ) -> bool:
        """Send file payload to interaction channel.

        :param Interaction interaction: Interaction context.
        :param WebhookMessage message: Status message to update.
        :param Path | None file_path: Path to send.
        :param str | None file_name: Optional output filename.
        :param notify_success: Whether to update status immediately after upload.
        :return bool: True when delivery succeeds.
        """
        if not file_path:
            _ = await self.edit_message(
                message, content="No files available", view=None
            )
            return False

        try:
            _ = await self.edit_message(message, content="Sending file...", view=None)
            if await get_file_size(file_path) > MAX_FILE_SIZE:
                _ = await self.edit_message(
                    message, content="File exceeds the upload limit", view=None
                )
                return False
            channel = interaction.channel
            if not isinstance(channel, discord.abc.Messageable):
                _ = await self.edit_message(
                    message,
                    content="No channel available",
                    view=None,
                )
                return False

            with contextlib.closing(discord.File(file_path, file_name)) as attachment:
                async with asyncio.timeout(60):
                    _ = await channel.send(file=attachment)
        except (OSError, discord.HTTPException):
            self.logger.exception("Failed to send file")
            with contextlib.suppress(discord.HTTPException):
                _ = await self.edit_message(message, content="Failed to send file")
            return False
        if notify_success:
            await self._notify_file_sent(message)
        return True

    async def _notify_file_sent(self, message: WebhookMessage) -> None:
        """Report success without treating an expired status as a failed upload."""
        try:
            _ = await self.edit_message(message, content="File sent!", view=None)
        except discord.HTTPException:
            self.logger.warning(
                "File sent, but its status message could not be updated"
            )

    async def send_file_by_identifier(
        self,
        interaction: Interaction,
        message: WebhookMessage,
        identifier: str,
        content_type: str,
        *,
        view_factories: IdentifierViewFactories,
    ) -> None:
        """Deliver file by identifier, handling large-file choices interactively.

        :param Interaction interaction: Interaction context.
        :param WebhookMessage message: Status message.
        :param str identifier: Identifier to resolve file.
        :param str content_type: Content category.
        :param IdentifierViewFactories view_factories: View factory bundle.
        """
        file_data = await self._get_file_by_identifier(
            message,
            identifier,
            content_type,
        )
        if not file_data:
            return

        file_record, file_path = file_data
        _ = await self.edit_message(message, content="File Found!")

        if self.is_file_record_within_size_limit(file_record):
            file_name = self.build_delivery_filename(file_record, file_path)
            _ = await self.send_file(interaction, message, file_path, file_name)
            return

        size_str = self.human_readable_size(
            self._selected_file_size(file_record, file_path)
        )
        is_compressible = self.is_compressible_path(file_path)

        if is_compressible:
            decision_view = view_factories.compression_option_factory(30, file_record)
            text = (
                f"File is too large to send ({size_str})\n"
                "Would you like to try compressing it first?"
            )
        else:
            decision_view = view_factories.sending_confirmation_factory(15)
            text = f"File is too large to send ({size_str})"

        if not isinstance(decision_view, ui.View):
            msg = "Decision factories must return a Discord View"
            raise TypeError(msg)
        _ = await self.edit_message(
            message,
            content=text,
            view=decision_view,
        )
        _ = await decision_view.wait()

        if decision_view.choice is None:
            _ = await self.edit_message(
                message,
                content="Confirmation timed out",
                view=None,
            )
            return

        if not decision_view.choice:
            _ = await self.edit_message(message, content="Cancelled", view=None)
            return

        if is_compressible and decision_view.choice == "compress":
            await self._handle_compression_flow(
                interaction,
                message,
                file_record,
                is_new_file=False,
            )
            return

        file_name = self.build_delivery_filename(file_record, file_path)
        _ = await self.send_file(interaction, message, file_path, file_name)

    async def send_random_file(
        self,
        interaction: Interaction,
        message: WebhookMessage,
        guild_id: str,
        content_type: str,
        *,
        increment_send_count: bool = True,
    ) -> None:
        """Deliver random file for guild/category and update send stats.

        :param Interaction interaction: Interaction context.
        :param WebhookMessage message: Status message.
        :param str guild_id: Guild identifier.
        :param str content_type: Content category.
        :param bool increment_send_count: Whether to increment send count on success.
        """
        key = (guild_id, content_type)
        lock = self._delivery_locks.setdefault(key, asyncio.Lock())
        # Keep a strong reference while waiting; unused guild locks can be collected.
        async with lock:
            # A previous upload can have succeeded before accounting failed or was
            # cancelled. Reconcile it before allowing another selection in this scope.
            await self._flush_pending_usage(key)
            result = await self._get_random_file(message, guild_id, content_type)
            if not result:
                return

            file_record, file_path = result
            file_name = self.build_delivery_filename(file_record, file_path)
            success = await self.send_file(
                interaction, message, file_path, file_name, notify_success=False
            )

            if success and increment_send_count:
                self._pending_usage[key] = file_record.file_hash
                await self._flush_pending_usage(key)
            if success:
                await self._notify_file_sent(message)

    async def _flush_pending_usage(self, key: tuple[str, str]) -> None:
        """Retain pending accounting until persistence confirms the update."""
        if file_hash := self._pending_usage.get(key):
            await self.bot.file_manager.increment_send_count(file_hash, key[0])
            del self._pending_usage[key]

    async def add_file_flow(
        self,
        interaction: Interaction,
        message: WebhookMessage,
        file_record: FileRecord,
        *,
        compression_confirmation_factory: CompressionConfirmationFactory,
    ) -> None:
        """Handle add-file pipeline including optional compression.

        :param Interaction interaction: Interaction context.
        :param WebhookMessage message: Status message.
        :param FileRecord file_record: Downloaded file record.
        :param CompressionConfirmationFactory compression_confirmation_factory:
            View factory.
        """
        if file_record.file_size > MAX_FILE_SIZE:
            timeout = 60
            confirmation_view = compression_confirmation_factory(file_record, timeout)
            if not isinstance(confirmation_view, ui.View):
                msg = "Confirmation factories must return a Discord View"
                raise TypeError(msg)
            expires_at = format_dt(
                discord.utils.utcnow() + datetime.timedelta(seconds=timeout),
                "R",
            )

            size = self.human_readable_size(file_record.file_size)
            text = (
                f"File size ({size}) exceeds the limit!\n"
                "Would you like to compress before adding?\n"
                f"This dialog expires {expires_at}"
            )

            message = await self.edit_message(
                message,
                content=text,
                view=confirmation_view,
            )
            _ = await confirmation_view.wait()

            if confirmation_view.choice is None:
                _ = await self.edit_message(
                    message,
                    content="Confirmation timed out",
                    view=None,
                )
                await self.bot.file_manager.discard_pending_file(file_record)
                return

            if not confirmation_view.choice:
                await self.bot.file_manager.discard_pending_file(file_record)
                return

            await self._handle_compression_flow(
                interaction,
                message,
                file_record,
                is_new_file=True,
            )
            return

        try:
            final_record = await self.bot.file_manager.add_file_to_db(file_record)
            if not final_record:
                _ = await self.edit_message(message, content="Failed to add file")
                return

            success_message = "Successfully added file!\n" + self.format_record_display(
                final_record,
            )
            _ = await self.edit_message(message, content=success_message)
        except (
            OSError,
            RuntimeError,
            ValueError,
            aiosqlite.Error,
            discord.HTTPException,
        ) as error:
            self.logger.exception("Failed to add file")
            await interaction.followup.send(f"Failed to add file: {error!s}")
            await self.bot.file_manager.discard_pending_file(file_record)

    async def _handle_compression_flow(
        self,
        interaction: Interaction,
        message: WebhookMessage,
        file_record: FileRecord,
        *,
        is_new_file: bool = False,
    ) -> None:
        """Handle compression and post-compression persistence.

        :param Interaction interaction: Interaction context.
        :param WebhookMessage message: Status message.
        :param FileRecord file_record: Source file metadata.
        :param bool is_new_file: Whether source record is pending insert.
        """
        _ = await self.edit_message(message, content="Compressing file...", view=None)

        try:
            compressed_record = await self.bot.file_manager.compress_file(file_record)
            if not compressed_record:
                _ = await self.edit_message(message, content="Compression failed")
                if is_new_file:
                    await self.bot.file_manager.discard_pending_file(file_record)
                return

            if is_new_file:
                # The upload owner must be able to clean both outputs on cancellation.
                file_record.converted_path = compressed_record.file_path
                file_record.converted_hash = compressed_record.file_hash
                file_record.converted_size = compressed_record.file_size
                final_record = FileRecord(
                    file_path=file_record.file_path,
                    file_hash=file_record.file_hash,
                    file_size=file_record.file_size,
                    category=file_record.category,
                    created_at=file_record.created_at,
                    converted_path=compressed_record.file_path,
                    converted_hash=compressed_record.file_hash,
                    converted_size=compressed_record.file_size,
                )

                inserted_record = await self.bot.file_manager.add_file_to_db(
                    final_record,
                )
                if not inserted_record:
                    _ = await self.edit_message(
                        message,
                        content="Failed to add compressed file",
                    )
                    return

                success_message = (
                    "Successfully compressed and added file!\n"
                    + self.format_record_display(inserted_record)
                )
                _ = await self.edit_message(message, content=success_message)
                return

            updated_record = await self.bot.file_manager.db.update_converted_file(
                file_record.file_hash,
                compressed_record.file_path,
                compressed_record.file_hash,
                compressed_record.file_size,
            )
            if not updated_record:
                _ = await self.edit_message(
                    message, content="Failed to update file record"
                )
                return

            compressed_size = self.human_readable_size(compressed_record.file_size)
            original_size = self.human_readable_size(file_record.file_size)
            file_name = self.build_delivery_filename(
                compressed_record,
                compressed_record.file_path,
            )

            success = await self.send_file(
                interaction,
                message,
                compressed_record.file_path,
                file_name,
            )
            if success:
                _ = await self.edit_message(
                    message,
                    content=f"Compressed! ({original_size} → {compressed_size})",
                )
        except (
            OSError,
            RuntimeError,
            ValueError,
            aiosqlite.Error,
            discord.HTTPException,
        ) as error:
            self.logger.exception("Compression flow failed")
            _ = await self.edit_message(
                message, content=f"Compression failed: {error!s}"
            )
            if is_new_file:
                await self.bot.file_manager.discard_pending_file(file_record)
