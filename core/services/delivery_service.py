"""Select local media, coordinate delivery and record successful guild sends."""

from __future__ import annotations

import asyncio
import contextlib
from collections import OrderedDict
from collections.abc import Callable
from datetime import timedelta
from time import monotonic
from typing import TYPE_CHECKING, Protocol, Unpack
from weakref import WeakValueDictionary

import aiosqlite
import discord
from discord import Interaction, ui
from discord.utils import format_dt

from config import CATEGORY_MAP, PRIVATE_DIR
from core.diagnostics import log_operation_error
from core.discord_interaction_utils import (
    PrivateResponseEdit,
    delivery_limit,
    edit_private_response,
    run_with_expiry_notice,
    send_public_media,
    try_private_status,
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
from utils.media.limits import ENCODING_DEADLINE
from utils.task_utils import finish_owned_task

if TYPE_CHECKING:
    import logging
    from pathlib import Path

    from core.services.file_manager import FileManager

_PRIVATE_CATEGORY = CATEGORY_MAP[PRIVATE_DIR]
_MP4_WARNING = "\nMP4 can lose transparency and may play without looping."
_UNCERTAIN_SECONDS = 120
_MAX_UNCERTAIN_SENDS = 10_000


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
        get_file_manager: Callable[[], FileManager],
        logger: logging.Logger,
        emoji_provider: EmojiProvider,
    ) -> None:
        """Initialize service dependencies.

        :param get_file_manager: Access the manager once bot resources are ready.
        :param logging.Logger logger: Logger for operational diagnostics.
        :param EmojiProvider emoji_provider: Function for selecting random emoji text.
        """
        self._get_file_manager: Callable[[], FileManager] = get_file_manager
        self.logger: logging.Logger = logger
        self._emoji_provider: EmojiProvider = emoji_provider
        self._delivery_locks: WeakValueDictionary[tuple[str, str], asyncio.Lock] = (
            WeakValueDictionary()
        )
        self._pending_usage: dict[tuple[str, str], str] = {}
        self._uncertain_uploads: OrderedDict[tuple[str, str, str], float] = (
            OrderedDict()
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

    async def edit_status(
        self, interaction: Interaction, **fields: Unpack[PrivateResponseEdit]
    ) -> None:
        """Edit the private panel, decorating any supplied content or embed."""
        emoji = self._emoji_provider(interaction.guild)
        content = fields.get("content")
        if content is not None and content != "":
            fields["content"] = f"{content} {emoji}"
        embed = fields.get("embed")
        if embed is not None:
            decorated = embed.copy()
            _ = decorated.add_field(name=" ", value=emoji)
            fields["embed"] = decorated
        await edit_private_response(interaction, **fields)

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
        self,
        interaction: Interaction,
        key: tuple[str, str],
        target_size: int,
    ) -> FileRecord | None:
        """Find or prepare an unsent file for the requested channel limit."""
        guild_id, category = key
        now = monotonic()
        while (
            self._uncertain_uploads
            and next(iter(self._uncertain_uploads.values())) <= now
        ):
            _ = self._uncertain_uploads.popitem(last=False)
        excluded = {
            file_hash
            for guild, kind, file_hash in self._uncertain_uploads
            if (guild, kind) == key
        }
        try:
            async with asyncio.timeout(ENCODING_DEADLINE + 60):
                record = await run_with_expiry_notice(
                    interaction,
                    self._get_file_manager().fetch_unsent_file(
                        guild_id,
                        category,
                        target_size=target_size,
                        excluded_hashes=excluded or None,
                    ),
                )
        except NoReadyFileError as error:
            await self.try_status(interaction, str(error))
            return None
        except TimeoutError:
            await self.try_status(
                interaction, MEDIA_FAILURE_TEXT[PreparationFailure.COMPRESSION_TIMEOUT]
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
            log_operation_error(
                self.logger,
                "Local file selection",
                error,
                unexpected=reason is MediaFailure.UNEXPECTED_ERROR,
            )
            await self.try_status(interaction, MEDIA_FAILURE_TEXT[reason])
            return None
        if record is None:
            text = (
                MEDIA_FAILURE_TEXT[MediaFailure.DELIVERY_UNKNOWN]
                if excluded
                else f"No {category} available"
            )
            await self.try_status(interaction, text)
        return record

    async def send_file(
        self,
        interaction: Interaction,
        file_path: Path | None,
        file_name: str | None = None,
        *,
        nsfw: bool = False,
        on_uncertain: Callable[[], None] | None = None,
    ) -> bool:
        """Send a ready file through the public channel and report refusal privately."""
        if file_path is None:
            await self.try_status(
                interaction, MEDIA_FAILURE_TEXT[PreparationFailure.SOURCE_MISSING]
            )
            return False
        size = 0
        try:
            size = await get_file_size(file_path)
            if size > delivery_limit(interaction):
                await self.try_status(interaction, "The file exceeds the upload limit.")
                return False
            await self.try_status(interaction, "Sending file...")
            with contextlib.closing(discord.File(file_path, file_name)) as attachment:
                try:
                    _ = await send_public_media(interaction, attachment, nsfw=nsfw)
                except asyncio.CancelledError:
                    if on_uncertain is not None:
                        on_uncertain()
                    raise
        except MediaError as error:
            if (
                error.reason is MediaFailure.DELIVERY_UNKNOWN
                and on_uncertain is not None
            ):
                on_uncertain()
            log_operation_error(
                self.logger,
                f"Local upload {file_path.suffix} ({size} bytes)",
                error,
                unexpected=False,
            )
            await self.try_status(interaction, MEDIA_FAILURE_TEXT[error.reason])
        except FileNotFoundError:
            await self.try_status(
                interaction, MEDIA_FAILURE_TEXT[PreparationFailure.SOURCE_MISSING]
            )
        except OSError as error:
            log_operation_error(
                self.logger, "Local media storage", error, unexpected=False
            )
            await self.try_status(
                interaction, MEDIA_FAILURE_TEXT[MediaFailure.STORAGE_ERROR]
            )
        else:
            return True
        return False

    async def try_status(
        self, interaction: Interaction, content: str, *, require_active: bool = False
    ) -> None:
        """Refresh optional local status text using the usual emoji."""
        emoji = self._emoji_provider(interaction.guild)
        await try_private_status(
            interaction,
            f"{content} {emoji}" if content else content,
            require_active=require_active,
        )

    async def _choose(
        self,
        interaction: Interaction,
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
            await self.edit_status(interaction, content=content, view=view)
            _ = await view.wait()
        finally:
            view.stop()
        if view.choice is None:
            await self.try_status(interaction, "Confirmation timed out")
        elif view.choice is MediaChoice.CANCEL:
            await self.try_status(interaction, "Operation cancelled")
        return view.choice

    async def send_file_by_identifier(
        self,
        interaction: Interaction,
        identifier: str,
        content_type: str,
        *,
        view_factory: DecisionFactory,
    ) -> None:
        """Deliver only the selected record, prompting before a new conversion."""
        record = await self._get_file_manager().find_file(identifier, content_type)
        if record is None:
            await self.try_status(interaction, "Invalid file identifier")
            return

        await self.try_status(interaction, "File Found!")
        limit = delivery_limit(interaction)
        path = await available_file_path(record, limit)
        if path is None:
            record = await self._prepare_existing(interaction, record, view_factory)
            if record is None:
                return
            path = await available_file_path(record, limit)
        if await self._send_record(interaction, record, path):
            await self.try_status(interaction, "File sent!")

    async def _send_record(
        self,
        interaction: Interaction,
        record: FileRecord,
        path: Path | None,
        *,
        on_uncertain: Callable[[], None] | None = None,
    ) -> bool:
        """Send a record with the selected variant's extension and access policy."""
        filename = self.build_delivery_filename(record, path) if path else None
        return await self.send_file(
            interaction,
            path,
            filename,
            nsfw=record.category == _PRIVATE_CATEGORY,
            on_uncertain=on_uncertain,
        )

    async def _prepare_existing(
        self,
        interaction: Interaction,
        record: FileRecord,
        view_factory: DecisionFactory,
    ) -> FileRecord | None:
        """Offer applicable conversions for an explicitly selected file."""
        if not self.is_compressible_path(record.file_path):
            await self.try_status(
                interaction, MEDIA_FAILURE_TEXT[PreparationFailure.UNSUPPORTED_FORMAT]
            )
            return None
        try:
            size = await get_file_size(record.file_path)
        except FileNotFoundError:
            await self.try_status(
                interaction, MEDIA_FAILURE_TEXT[PreparationFailure.SOURCE_MISSING]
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
        if await self._choose(interaction, view, prompt) is not MediaChoice.COMPRESS:
            return None
        limit = delivery_limit(interaction)
        try:
            await self.try_status(interaction, "Compressing file...")
            return await run_with_expiry_notice(
                interaction,
                self._get_file_manager().compress_file_into_db(record, limit),
            )
        except (FileTooLargeError, PreparationError) as error:
            if (
                isinstance(error, FileTooLargeError)
                and record.file_path.suffix.lower() == ".gif"
            ):
                return await self._prepare_existing_mp4(
                    interaction, record, view_factory, error
                )
            await self.try_status(interaction, self._preparation_failure(error))
            return None

    async def _prepare_existing_mp4(
        self,
        interaction: Interaction,
        record: FileRecord,
        view_factory: DecisionFactory,
        failure: FileTooLargeError,
    ) -> FileRecord | None:
        """Try MP4 only after explicit consent for this GIF."""
        view = view_factory(interaction.user.id, MediaChoice.MP4, MediaChoice.CANCEL)
        if (
            await self._choose(
                interaction, view, self._preparation_failure(failure) + _MP4_WARNING
            )
            is not MediaChoice.MP4
        ):
            return None
        await self.try_status(interaction, "Preparing an MP4...")
        try:
            return await run_with_expiry_notice(
                interaction,
                self._get_file_manager().compress_file_into_db(
                    record, delivery_limit(interaction), gif_to_mp4=True
                ),
            )
        except (PreparationError, FileTooLargeError) as error:
            await self.try_status(interaction, self._preparation_failure(error))
            return None

    async def send_random_file(
        self,
        interaction: Interaction,
        content_type: str,
    ) -> None:
        """Serialize selection, upload and accounting per guild and category."""
        guild_id = (
            str(interaction.guild_id)
            if interaction.guild_id is not None
            else f"user_{interaction.user.id}"
        )
        key = (guild_id, content_type)
        lock = self._delivery_locks.setdefault(key, asyncio.Lock())
        limit = delivery_limit(interaction)
        async with lock:
            await self._flush_pending_usage(key)
            record = await self._get_random_file(interaction, key, limit)
            if record is None:
                return
            path = await available_file_path(record, limit)
            file_hash = record.file_hash
            if not await self._send_record(
                interaction,
                record,
                path,
                on_uncertain=lambda: self._mark_uncertain(key, file_hash),
            ):
                return
            self._pending_usage[key] = file_hash
            await self._flush_pending_usage(key)
        await self.try_status(interaction, "File sent!")

    def _mark_uncertain(self, key: tuple[str, str], file_hash: str) -> None:
        """Temporarily skip a file whose Discord receipt was lost."""
        upload_key = (*key, file_hash)
        self._uncertain_uploads[upload_key] = monotonic() + _UNCERTAIN_SECONDS
        self._uncertain_uploads.move_to_end(upload_key)
        if len(self._uncertain_uploads) > _MAX_UNCERTAIN_SENDS:
            _ = self._uncertain_uploads.popitem(last=False)

    async def _flush_pending_usage(self, key: tuple[str, str]) -> None:
        """Retain pending accounting until persistence confirms the update."""
        if (file_hash := self._pending_usage.get(key)) is not None:
            await finish_owned_task(
                asyncio.create_task(self._persist_usage(key, file_hash))
            )

    async def _persist_usage(self, key: tuple[str, str], file_hash: str) -> None:
        """Finish both the database write and removal from pending accounting."""
        await self._get_file_manager().increment_send_count(file_hash, key[0])
        del self._pending_usage[key]

    async def add_file_flow(
        self,
        interaction: Interaction,
        file_record: FileRecord,
        *,
        view_factory: DecisionFactory,
    ) -> None:
        """Publish the original and any fitting conversion."""
        limit = delivery_limit(interaction)
        if file_record.file_size > limit and not await self._prepare_upload(
            interaction, file_record, view_factory
        ):
            return

        inserted = await self._get_file_manager().add_file_to_db(file_record)
        if inserted is None:
            await self.try_status(interaction, "Failed to add file.")
            return
        ready = await available_file_path(inserted, limit)
        if ready is None:
            text = "Original saved. It is currently too large to send."
        elif ready == file_record.converted_path:
            text = "Successfully compressed and added file!"
        else:
            text = "Successfully added file!"
        await self.try_status(
            interaction, f"{text}\n{self.format_record_display(inserted)}"
        )

    async def _prepare_upload(
        self,
        interaction: Interaction,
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
        choice = await self._choose(interaction, view, text, show_expiry=True)
        if choice is not MediaChoice.COMPRESS:
            return choice is MediaChoice.KEEP
        try:
            await self._compress_upload(interaction, record)
        except (FileTooLargeError, PreparationError) as error:
            return await self._resolve_upload_failure(
                interaction, record, view_factory, error
            )
        return True

    async def _resolve_upload_failure(
        self,
        interaction: Interaction,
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
            interaction, view_factory(interaction.user.id, *alternatives), text
        )
        if choice is not MediaChoice.MP4:
            return choice is MediaChoice.KEEP
        try:
            await self._compress_upload(interaction, record, gif_to_mp4=True)
        except (FileTooLargeError, PreparationError) as mp4_error:
            view = view_factory(
                interaction.user.id, MediaChoice.KEEP, MediaChoice.CANCEL
            )
            return (
                await self._choose(
                    interaction, view, self._preparation_failure(mp4_error)
                )
                is MediaChoice.KEEP
            )
        return True

    async def _compress_upload(
        self,
        interaction: Interaction,
        record: FileRecord,
        *,
        gif_to_mp4: bool = False,
    ) -> None:
        """Attach the fitting candidate to its pending upload before publication."""
        await self.try_status(interaction, "Compressing file...")
        converted = await self._get_file_manager().compress_file(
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
