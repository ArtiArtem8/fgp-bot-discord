"""Select local media, coordinate delivery and record successful guild sends."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable, Sequence
from datetime import timedelta
from enum import Enum
from typing import TYPE_CHECKING, Protocol, TypedDict
from weakref import WeakValueDictionary

import aiohttp
import aiosqlite
import discord
from discord import Interaction, InteractionMessage, WebhookMessage, ui
from discord.utils import format_dt

from config import CATEGORY_MAP, MAX_FILE_SIZE, PRIVATE_DIR
from core.discord_interaction_utils import (
    NO_MENTIONS,
    delivery_limit,
    send_public_media,
)
from core.exceptions import (
    MEDIA_FAILURE_TEXT,
    FileTooLargeError,
    MediaError,
    MediaFailure,
    NoReadyFileError,
)
from core.models import FileConversion, FileRecord
from core.models.enums import MediaChoice
from core.services.file_variants import available_file_path
from utils import get_file_size
from utils.media.errors import PreparationError, PreparationFailure
from utils.media.formats import MEDIA_SUFFIXES

if TYPE_CHECKING:
    import logging
    from pathlib import Path

type StatusMessage = WebhookMessage | InteractionMessage
_PRIVATE_CATEGORY = CATEGORY_MAP[PRIVATE_DIR]
_MP4_WARNING = "\nMP4 can lose transparency and may play without looping."


class Unset(Enum):
    """Distinguish omitted edit values from explicitly cleared fields."""

    VALUE = "unset"


UNSET = Unset.VALUE


class MessageEdit(TypedDict, total=False):
    """Only the message fields explicitly requested by the caller."""

    content: str | None
    view: ui.View | None
    embed: discord.Embed | None


class FileManagerProtocol(Protocol):
    """File manager contract required by local delivery workflows."""

    async def compress_file_into_db(
        self,
        file_record: FileRecord,
        target_size: int = MAX_FILE_SIZE,
        *,
        gif_to_mp4: bool = False,
    ) -> FileRecord | None:
        """Prepare and publish a stored file's conversion with shared ownership."""
        ...

    async def fetch_unsent_file(
        self,
        guild_id: str,
        category: str,
        *,
        target_size: int = MAX_FILE_SIZE,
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
        *,
        gif_to_mp4: bool = False,
    ) -> FileRecord:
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


class DecisionPanel(Protocol):
    """Expose choices and lifecycle for a media view."""

    @property
    def choice(self) -> MediaChoice | None:
        """Return the accepted choice when available."""
        ...

    async def wait(self) -> bool:
        """Wait for an accepted choice or expiration."""
        ...

    def stop(self) -> None:
        """Stop accepting clicks."""
        ...


type DecisionFactory = Callable[[int, *tuple[MediaChoice, ...]], DecisionPanel]
type EmojiProvider = Callable[[discord.Guild | None], str]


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
            if interaction.guild_id is not None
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
    def _selected_file_hash(file: FileRecord, selected_path: Path) -> str:
        """Resolve hash matching selected delivery path.

        :param FileRecord file: Source file record.
        :param Path selected_path: Chosen path for sending.
        :return str: Hash corresponding to selected path.
        """
        if selected_path != file.file_path and file.conversion is not None:
            return file.conversion.file_hash
        return file.file_hash

    @staticmethod
    def is_compressible_path(file_path: Path) -> bool:
        """Determine if file extension supports compression workflow.

        :param Path file_path: Path to evaluate.
        :return bool: True when extension is supported for compression.
        """
        return file_path.suffix.lower() in MEDIA_SUFFIXES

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
        message: StatusMessage,
        *,
        content: str | Unset | None = UNSET,
        view: ui.View | Unset | None = UNSET,
        embed: discord.Embed | Unset | None = UNSET,
    ) -> StatusMessage:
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
            fields["content"] = (
                f"{content} {emoji}"
                if content is not None and content != ""
                else content
            )
        if not isinstance(view, Unset):
            fields["view"] = view
        if not isinstance(embed, Unset):
            if embed is not None:
                embed = embed.copy()
                _ = embed.add_field(name=" ", value=emoji)
            fields["embed"] = embed
        async with asyncio.timeout(10):
            return await message.edit(allowed_mentions=NO_MENTIONS, **fields)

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

        conversion = file_record.conversion
        if conversion is not None:
            size = self.human_readable_size(conversion.file_size)
            message += (
                f"- Compressed size: {size}\n"
                f"- Compressed hash: `{conversion.file_hash}`\n"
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
        conversion = file_record.conversion
        _ = embed.add_field(
            name="Converted Size",
            value=self.human_readable_size(conversion.file_size)
            if conversion is not None
            else "Not converted",
        )
        _ = embed.add_field(
            name="Converted Hash",
            value=f"`{conversion.file_hash}`"
            if conversion is not None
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
        self, message: StatusMessage, guild_id: str, category: str, target_size: int
    ) -> FileRecord | None:
        """Find or prepare an unsent file for the requested channel limit."""
        try:
            async with asyncio.timeout(360):
                record = await self.bot.file_manager.fetch_unsent_file(
                    guild_id, category, target_size=target_size
                )
        except NoReadyFileError as error:
            _ = await self.edit_message(message, content=str(error), view=None)
            return None
        except TimeoutError:
            await self._finish_status(
                message, MEDIA_FAILURE_TEXT[PreparationFailure.COMPRESSION_TIMEOUT]
            )
            return None
        except (MediaError, aiosqlite.Error, OSError, RuntimeError) as error:
            if isinstance(error, MediaError):
                reason = error.reason
            elif isinstance(error, aiosqlite.Error):
                reason = MediaFailure.DATABASE_ERROR
            elif isinstance(error, OSError):
                reason = MediaFailure.STORAGE_ERROR
            else:
                reason = MediaFailure.UNEXPECTED_ERROR
            self.logger.warning("Local selection failed (%s)", reason.value)
            await self._finish_status(message, MEDIA_FAILURE_TEXT[reason])
            return None
        if record is None:
            _ = await self.edit_message(
                message, content=f"No {category} available", view=None
            )
        return record

    async def send_file(
        self,
        interaction: Interaction,
        message: StatusMessage,
        file_path: Path | None,
        file_name: str | None = None,
        *,
        nsfw: bool = False,
    ) -> bool:
        """Send a ready file through the public channel and report refusal privately."""
        if file_path is None:
            await self._finish_status(
                message, MEDIA_FAILURE_TEXT[PreparationFailure.SOURCE_MISSING]
            )
            return False
        try:
            size = await get_file_size(file_path)
            if size > delivery_limit(interaction):
                await self._finish_status(message, "The file exceeds the upload limit.")
                return False
            _ = await self.edit_message(message, content="Sending file...", view=None)
            with contextlib.closing(discord.File(file_path, file_name)) as attachment:
                _ = await send_public_media(interaction, attachment, nsfw=nsfw)
        except MediaError as error:
            self.logger.warning("Local send ended (%s)", error.reason.value)
            await self._finish_status(message, MEDIA_FAILURE_TEXT[error.reason])
        except FileNotFoundError:
            await self._finish_status(
                message, MEDIA_FAILURE_TEXT[PreparationFailure.SOURCE_MISSING]
            )
        except (discord.HTTPException, aiohttp.ClientError, TimeoutError) as error:
            self.logger.warning("Private status unavailable (%s)", type(error).__name__)
        except OSError as error:
            self.logger.warning(
                "Local media storage unavailable (%s)", type(error).__name__
            )
            await self._finish_status(
                message, MEDIA_FAILURE_TEXT[MediaFailure.STORAGE_ERROR]
            )
        else:
            return True
        return False

    async def _finish_status(self, message: StatusMessage, content: str) -> None:
        """Update the private status after the operation's outcome is settled."""
        try:
            _ = await self.edit_message(message, content=content, view=None)
        except (discord.HTTPException, aiohttp.ClientError, OSError) as error:
            self.logger.warning(
                "Local media status unavailable (%s)", type(error).__name__
            )

    async def _choose(
        self,
        message: StatusMessage,
        view: DecisionPanel,
        content: str,
        *,
        show_expiry: bool = False,
    ) -> MediaChoice | None:
        """Wait for a choice, removing controls on every terminal path."""
        if not isinstance(view, ui.View):
            msg = "Decision factories must return a Discord View"
            raise TypeError(msg)
        if show_expiry and view.timeout is not None:
            expires_at = discord.utils.utcnow() + timedelta(seconds=view.timeout)
            content += f"\nThis dialog expires {format_dt(expires_at, 'R')}"
        try:
            _ = await self.edit_message(message, content=content, view=view)
            _ = await view.wait()
        finally:
            view.stop()
        if view.choice is None:
            await self._finish_status(message, "Confirmation timed out")
        elif view.choice is MediaChoice.CANCEL:
            await self._finish_status(message, "Operation cancelled")
        return view.choice

    async def send_file_by_identifier(
        self,
        interaction: Interaction,
        message: StatusMessage,
        identifier: str,
        content_type: str,
        *,
        view_factory: DecisionFactory,
    ) -> None:
        """Deliver only the selected record, prompting before a new conversion."""
        record = await self.bot.file_manager.find_file(identifier, content_type)
        if record is None:
            await self._finish_status(message, "Invalid file identifier")
            return

        _ = await self.edit_message(message, content="File Found!")
        limit = delivery_limit(interaction)
        path = await available_file_path(record, limit)
        if path is None:
            record = await self._prepare_existing(
                interaction, message, record, view_factory
            )
            if record is None:
                return
            path = await available_file_path(record, limit)
        if await self._send_record(interaction, message, record, path):
            await self._finish_status(message, "File sent!")

    async def _send_record(
        self,
        interaction: Interaction,
        message: StatusMessage,
        record: FileRecord,
        path: Path | None,
    ) -> bool:
        """Send a record with the selected variant's extension and access policy."""
        filename = self.build_delivery_filename(record, path) if path else None
        return await self.send_file(
            interaction,
            message,
            path,
            filename,
            nsfw=record.category == _PRIVATE_CATEGORY,
        )

    async def _prepare_existing(
        self,
        interaction: Interaction,
        message: StatusMessage,
        record: FileRecord,
        view_factory: DecisionFactory,
    ) -> FileRecord | None:
        """Offer applicable conversions for an explicitly selected file."""
        if not self.is_compressible_path(record.file_path):
            await self._finish_status(
                message, MEDIA_FAILURE_TEXT[PreparationFailure.UNSUPPORTED_FORMAT]
            )
            return None
        try:
            size = await get_file_size(record.file_path)
        except FileNotFoundError:
            await self._finish_status(
                message, MEDIA_FAILURE_TEXT[PreparationFailure.SOURCE_MISSING]
            )
            return None
        view = view_factory(
            interaction.user.id, MediaChoice.COMPRESS, MediaChoice.CANCEL
        )
        size_text = self.human_readable_size(size)
        prompt = (
            f"File is too large to send ({size_text})\n"
            "Would you like to try compressing it first?"
        )
        if await self._choose(message, view, prompt) is not MediaChoice.COMPRESS:
            return None
        limit = delivery_limit(interaction)
        try:
            _ = await self.edit_message(
                message, content="Compressing file...", view=None
            )
            return await self.bot.file_manager.compress_file_into_db(record, limit)
        except (FileTooLargeError, PreparationError) as error:
            if (
                isinstance(error, FileTooLargeError)
                and record.file_path.suffix.lower() == ".gif"
            ):
                return await self._prepare_existing_mp4(
                    interaction, message, record, view_factory, error
                )
            await self._finish_status(message, self._preparation_failure(error))
            return None

    async def _prepare_existing_mp4(
        self,
        interaction: Interaction,
        message: StatusMessage,
        record: FileRecord,
        view_factory: DecisionFactory,
        failure: FileTooLargeError,
    ) -> FileRecord | None:
        """Try MP4 only after explicit consent for this GIF."""
        view = view_factory(interaction.user.id, MediaChoice.MP4, MediaChoice.CANCEL)
        if (
            await self._choose(
                message, view, self._preparation_failure(failure) + _MP4_WARNING
            )
            is not MediaChoice.MP4
        ):
            return None
        _ = await self.edit_message(message, content="Preparing an MP4...", view=None)
        try:
            return await self.bot.file_manager.compress_file_into_db(
                record, delivery_limit(interaction), gif_to_mp4=True
            )
        except (PreparationError, FileTooLargeError) as error:
            await self._finish_status(message, self._preparation_failure(error))
            return None

    async def send_random_file(
        self,
        interaction: Interaction,
        message: StatusMessage,
        guild_id: str,
        content_type: str,
        *,
        increment_send_count: bool = True,
    ) -> None:
        """Serialize selection, upload and accounting per guild and category."""
        key = (guild_id, content_type)
        lock = self._delivery_locks.setdefault(key, asyncio.Lock())
        limit = delivery_limit(interaction)
        async with lock:
            await self._flush_pending_usage(key)
            record = await self._get_random_file(message, guild_id, content_type, limit)
            if record is None:
                return
            path = await available_file_path(record, limit)
            if not await self._send_record(interaction, message, record, path):
                return
            if increment_send_count:
                self._pending_usage[key] = record.file_hash
                await self._flush_pending_usage(key)
        await self._finish_status(message, "File sent!")

    async def _flush_pending_usage(self, key: tuple[str, str]) -> None:
        """Retain pending accounting until persistence confirms the update."""
        if (file_hash := self._pending_usage.get(key)) is not None:
            await self.bot.file_manager.increment_send_count(file_hash, key[0])
            del self._pending_usage[key]

    async def add_file_flow(
        self,
        interaction: Interaction,
        message: StatusMessage,
        file_record: FileRecord,
        *,
        view_factory: DecisionFactory,
    ) -> None:
        """Publish the original and any fitting conversion."""
        limit = delivery_limit(interaction)
        if file_record.file_size > limit and not await self._prepare_upload(
            interaction, message, file_record, view_factory
        ):
            return

        inserted = await self.bot.file_manager.add_file_to_db(file_record)
        if inserted is None:
            await self._finish_status(message, "Failed to add file.")
            return
        ready = await available_file_path(inserted, limit)
        if ready is None:
            text = "Original saved. It is currently too large to send."
        elif ready == file_record.converted_path:
            text = "Successfully compressed and added file!"
        else:
            text = "Successfully added file!"
        await self._finish_status(
            message, f"{text}\n{self.format_record_display(inserted)}"
        )

    async def _prepare_upload(
        self,
        interaction: Interaction,
        message: StatusMessage,
        record: FileRecord,
        view_factory: DecisionFactory,
    ) -> bool:
        """Confirm a conversion or an original-only upload, keeping ownership local."""
        choices = [MediaChoice.KEEP, MediaChoice.CANCEL]
        if self.is_compressible_path(record.file_path):
            choices.insert(0, MediaChoice.COMPRESS)
        view = view_factory(interaction.user.id, *choices)
        size = self.human_readable_size(record.file_size)
        text = f"File size ({size}) exceeds the limit!"
        if MediaChoice.COMPRESS in choices:
            text += "\nWould you like to compress before adding?"
        else:
            text += "\nWould you like to keep the original?"
        choice = await self._choose(message, view, text, show_expiry=True)
        if choice is not MediaChoice.COMPRESS:
            return choice is MediaChoice.KEEP
        try:
            await self._compress_upload(interaction, message, record)
        except (FileTooLargeError, PreparationError) as error:
            return await self._resolve_upload_failure(
                interaction, message, record, view_factory, error
            )
        return True

    async def _resolve_upload_failure(
        self,
        interaction: Interaction,
        message: StatusMessage,
        record: FileRecord,
        view_factory: DecisionFactory,
        error: FileTooLargeError | PreparationError,
    ) -> bool:
        """Offer MP4 for an oversized GIF and allow saving the original."""
        text = self._preparation_failure(error)
        alternatives = [MediaChoice.KEEP, MediaChoice.CANCEL]
        if (
            isinstance(error, FileTooLargeError)
            and record.file_path.suffix.lower() == ".gif"
        ):
            alternatives.insert(0, MediaChoice.MP4)
            text += _MP4_WARNING
        choice = await self._choose(
            message, view_factory(interaction.user.id, *alternatives), text
        )
        if choice is not MediaChoice.MP4:
            return choice is MediaChoice.KEEP
        try:
            await self._compress_upload(interaction, message, record, gif_to_mp4=True)
        except (FileTooLargeError, PreparationError) as mp4_error:
            view = view_factory(
                interaction.user.id, MediaChoice.KEEP, MediaChoice.CANCEL
            )
            return (
                await self._choose(message, view, self._preparation_failure(mp4_error))
                is MediaChoice.KEEP
            )
        return True

    async def _compress_upload(
        self,
        interaction: Interaction,
        message: StatusMessage,
        record: FileRecord,
        *,
        gif_to_mp4: bool = False,
    ) -> None:
        """Attach the fitting candidate to its pending upload before publication."""
        _ = await self.edit_message(message, content="Compressing file...", view=None)
        converted = await self.bot.file_manager.compress_file(
            record, delivery_limit(interaction), gif_to_mp4=gif_to_mp4
        )
        record.conversion = FileConversion(
            file_path=converted.file_path,
            file_hash=converted.file_hash,
            file_size=converted.file_size,
        )

    @classmethod
    def _preparation_failure(cls, error: FileTooLargeError | PreparationError) -> str:
        """Show measured sizes and safe preparation details."""
        if isinstance(error, PreparationError):
            return MEDIA_FAILURE_TEXT[error.reason]
        original = cls.human_readable_size(error.original_size or error.size_bytes)
        best = cls.human_readable_size(error.size_bytes)
        limit = cls.human_readable_size(error.max_size)
        return (
            "The file is still too large after compression. "
            f"Original {original}, best {best}, limit {limit}."
        )
