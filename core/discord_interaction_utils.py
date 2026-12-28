"""Discord interaction responses, channel policy and attachment delivery."""

import asyncio
import logging
import secrets
from collections.abc import Coroutine, Sequence
from http import HTTPStatus
from typing import TypedDict, Unpack

import aiohttp
import aiosqlite
import discord
from discord import Interaction, app_commands

from config import MAX_FILE_SIZE
from core.diagnostics import log_operation_error
from core.exceptions import MEDIA_FAILURE_TEXT, MediaError, MediaFailure
from utils.task_utils import cancel_owned_tasks

error_logger = logging.getLogger(__name__)
NO_MENTIONS = discord.AllowedMentions.none()
_PRIVATE_DEFER = "fgp_private_defer"
_EXPIRED_MARKER = "fgp_expired_token"
_EXPIRY_NOTICE_SECONDS = 20
_EXPIRY_NOTICE = "The private status expires soon. Preparing the file."
_UNKNOWN_TOKEN_CODES = {10015, 10062, 50027}
_GUILD_MEDIA_CHANNELS = (
    discord.TextChannel,
    discord.VoiceChannel,
    discord.StageChannel,
    discord.Thread,
)


class PrivateResponseEdit(TypedDict, total=False):
    """Fields to replace on an acknowledged private response."""

    content: str | None
    view: discord.ui.View | None
    embed: discord.Embed | None


async def defer_private(interaction: Interaction) -> None:
    """Remember the visibility of an acknowledged response for the error handler."""
    _ = await interaction.response.defer(thinking=True, ephemeral=True)
    interaction.extras[_PRIVATE_DEFER] = True


def _token_expired(interaction: Interaction) -> bool:
    return interaction.is_expired() or interaction.extras.get(_EXPIRED_MARKER) is True


async def edit_private_response(
    interaction: Interaction, **fields: Unpack[PrivateResponseEdit]
) -> None:
    """Edit a response already acknowledged privately by the caller."""
    if _token_expired(interaction):
        raise MediaError(MediaFailure.INTERACTION_EXPIRED)
    try:
        async with asyncio.timeout(10):
            _ = await interaction.edit_original_response(
                allowed_mentions=NO_MENTIONS, **fields
            )
    except (discord.HTTPException, aiohttp.ClientError, OSError) as error:
        raise MediaError(_private_status_failure(interaction, error)) from error


def _private_status_failure(interaction: Interaction, error: Exception) -> MediaFailure:
    """Record actual token invalidation independently of a failed panel edit."""
    if isinstance(error, discord.HTTPException) and error.code in _UNKNOWN_TOKEN_CODES:
        interaction.extras[_EXPIRED_MARKER] = True
        return MediaFailure.INTERACTION_EXPIRED
    if isinstance(error, discord.Forbidden):
        return MediaFailure.STATUS_FORBIDDEN
    return MediaFailure.STATUS_UNAVAILABLE


async def try_private_status(
    interaction: Interaction, content: str, *, require_active: bool = False
) -> None:
    """Make a best-effort edit without treating a status failure as a send failure."""
    if not require_active and _token_expired(interaction):
        return
    try:
        await edit_private_response(interaction, content=content, view=None)
    except MediaError as error:
        if require_active and error.reason is MediaFailure.INTERACTION_EXPIRED:
            raise
        log_operation_error(
            error_logger,
            _command_stage(interaction, "private status"),
            error,
            unexpected=False,
        )


async def run_with_expiry_notice[T](
    interaction: Interaction, work: Coroutine[object, object, T]
) -> T:
    """Keep the expiry notice scoped to work that owns the private panel."""
    if interaction.extras.get(_PRIVATE_DEFER) is not True or _token_expired(
        interaction
    ):
        return await work

    async def warn() -> None:
        remaining = (interaction.expires_at - discord.utils.utcnow()).total_seconds()
        await asyncio.sleep(max(0, remaining - _EXPIRY_NOTICE_SECONDS))
        await try_private_status(interaction, _EXPIRY_NOTICE)

    notice = asyncio.create_task(warn())
    try:
        return await work
    finally:
        await cancel_owned_tasks((notice,))


def delivery_limit(interaction: Interaction) -> int:
    """Apply the configured ceiling and any stricter Discord limit."""
    guild_limit = (
        interaction.guild.filesize_limit if interaction.guild else MAX_FILE_SIZE
    )
    # discord.py before 2.6 only exposes the guild limit.
    limit: object = getattr(interaction, "filesize_limit", None)
    if isinstance(limit, int):
        return min(MAX_FILE_SIZE, limit, guild_limit)
    return min(MAX_FILE_SIZE, guild_limit)


async def send_public_media(
    interaction: Interaction, file: discord.File, *, nsfw: bool
) -> discord.Message:
    """Send one attachment, returning Discord's confirmed message receipt."""
    channel = interaction.channel
    late_delivery = _token_expired(interaction)
    if late_delivery:
        channel = await _late_delivery_channel(interaction, nsfw=nsfw)
    if not isinstance(channel, discord.abc.Messageable) or (
        nsfw and _nsfw_channel_error(channel) is not None
    ):
        raise MediaError(MediaFailure.DELIVERY_FORBIDDEN)
    if not isinstance(channel, discord.DMChannel) and not _can_send_in_guild(
        interaction, channel, require_current_member=late_delivery
    ):
        raise MediaError(MediaFailure.DELIVERY_FORBIDDEN)
    try:
        async with asyncio.timeout(60):
            return await channel.send(
                file=file, allowed_mentions=NO_MENTIONS, nonce=secrets.token_hex(12)
            )
    except (discord.Forbidden, discord.NotFound) as error:
        raise MediaError(MediaFailure.DELIVERY_FORBIDDEN) from error
    except discord.RateLimited as error:
        raise MediaError(MediaFailure.DELIVERY_FAILED) from error
    except discord.HTTPException as error:
        reason = (
            MediaFailure.DELIVERY_FAILED
            if HTTPStatus.BAD_REQUEST <= error.status < HTTPStatus.INTERNAL_SERVER_ERROR
            else MediaFailure.DELIVERY_UNKNOWN
        )
        raise MediaError(reason) from error
    except (aiohttp.ClientError, OSError) as error:
        raise MediaError(MediaFailure.DELIVERY_UNKNOWN) from error


async def _late_delivery_channel(
    interaction: Interaction, *, nsfw: bool
) -> discord.abc.GuildChannel | discord.abc.PrivateChannel | discord.Thread:
    """Resolve the same destination after an acknowledged response has expired."""
    channel_id = interaction.channel_id
    if interaction.extras.get(_PRIVATE_DEFER) is not True or channel_id is None:
        raise MediaError(MediaFailure.INTERACTION_EXPIRED)
    try:
        async with asyncio.timeout(10):
            channel = await interaction.client.fetch_channel(channel_id)
            if nsfw and isinstance(channel, discord.Thread):
                parent = await interaction.client.fetch_channel(channel.parent_id)
                if (
                    not isinstance(parent, (discord.TextChannel, discord.ForumChannel))
                    or not parent.is_nsfw()
                ):
                    raise MediaError(MediaFailure.DELIVERY_FORBIDDEN)
    except (discord.Forbidden, discord.NotFound) as error:
        raise MediaError(MediaFailure.DELIVERY_FORBIDDEN) from error
    except (discord.DiscordException, aiohttp.ClientError, OSError) as error:
        raise MediaError(MediaFailure.DELIVERY_FAILED) from error
    if channel.id != channel_id:
        raise MediaError(MediaFailure.DELIVERY_FORBIDDEN)
    return channel


def nsfw_context_error(interaction: Interaction) -> str | None:
    """Explain why a channel cannot receive restricted media."""
    return _nsfw_channel_error(interaction.channel)


def _nsfw_channel_error(channel: object) -> str | None:
    """Check the age policy of the supplied channel or thread."""
    if isinstance(channel, discord.DMChannel):
        # Discord enforces 18+ and DM opt-in for the registered NSFW command.
        return None
    if isinstance(channel, _GUILD_MEDIA_CHANNELS):
        if channel.is_nsfw() is True:
            return None
        return "This command requires an age-restricted channel."
    return "This command needs an age-restricted channel or a DM with the bot."


def _can_send_in_guild(
    interaction: Interaction,
    channel: discord.abc.Messageable,
    *,
    require_current_member: bool,
) -> bool:
    """Require a bot installation and the current permissions to post attachments."""
    if not interaction.is_guild_integration() or not isinstance(
        channel, _GUILD_MEDIA_CHANNELS
    ):
        return False
    guild = interaction.guild
    member = guild.me if guild is not None else None
    if require_current_member and member is None:
        return False
    if isinstance(channel, discord.Thread) and channel.parent is None:
        return False
    permissions = (
        channel.permissions_for(member)
        if member is not None
        else interaction.app_permissions
    )
    send = (
        permissions.send_messages_in_threads
        if isinstance(channel, discord.Thread)
        else permissions.send_messages
    )
    return permissions.view_channel and send and permissions.attach_files


def _command_stage(interaction: Interaction, stage: str) -> str:
    command = interaction.command
    return f"{command.name if command is not None else 'Application command'} {stage}"


def _command_error_text(error: BaseException) -> str | None:
    """Select a safe status for an application command failure."""
    if isinstance(error, app_commands.CheckFailure):
        return "You cannot use this command here."
    if isinstance(error, MediaError):
        if error.reason is MediaFailure.INTERACTION_EXPIRED:
            return None
        return MEDIA_FAILURE_TEXT[error.reason]
    if isinstance(error, aiosqlite.Error):
        return MEDIA_FAILURE_TEXT[MediaFailure.DATABASE_ERROR]
    return "The command could not be completed. Please try again later."


async def report_command_error(
    interaction: Interaction, error: app_commands.AppCommandError
) -> None:
    """Resolve failed command responses without exposing exception details."""
    cause = (
        error.original if isinstance(error, app_commands.CommandInvokeError) else error
    )
    log_operation_error(
        error_logger,
        _command_stage(interaction, "execution"),
        cause,
        unexpected=not isinstance(
            cause, (app_commands.AppCommandError, MediaError, aiosqlite.Error)
        ),
    )
    text = _command_error_text(cause)
    if text is None or _token_expired(interaction):
        return
    try:
        if interaction.response.is_done():
            if (
                interaction.response.type
                == discord.InteractionResponseType.deferred_channel_message
            ):
                known_private = interaction.extras.get(_PRIVATE_DEFER) is True
                if (
                    known_private
                    or (await interaction.original_response()).flags.ephemeral
                ):
                    await edit_private_response(interaction, content=text, view=None)
                return
            await interaction.followup.send(
                text, ephemeral=True, allowed_mentions=NO_MENTIONS
            )
        else:
            _ = await interaction.response.send_message(
                text, ephemeral=True, allowed_mentions=NO_MENTIONS
            )
    except (discord.HTTPException, aiohttp.ClientError, OSError, MediaError) as failure:
        log_operation_error(
            error_logger,
            _command_stage(interaction, "error response"),
            failure,
            unexpected=False,
        )


def get_random_static_emoji(
    guild: discord.Guild | None,
    fallback_emojis: Sequence[discord.Emoji],
) -> str:
    """Return a random static emoji from guild emojis or fallback bot emojis.

    If no eligible static emoji is available, falls back to a unicode emoji.

    :param discord.Guild | None guild: Guild context used for guild emoji lookup.
    :param Sequence[discord.Emoji] fallback_emojis: Bot-level emojis used as fallback.
    :return str: String representation of the selected emoji.
    """
    source = guild.emojis if guild else fallback_emojis
    emoji_pool = [emoji for emoji in source if not emoji.animated and emoji.available]
    if not emoji_pool:
        return "🙂"
    return str(secrets.choice(emoji_pool))


def log_command_invocation(logger: logging.Logger, interaction: Interaction) -> None:
    """Log a normalized command invocation payload.

    :param logging.Logger logger: Logger instance used for writing debug records.
    :param Interaction interaction: Interaction context for the command call.
    """
    if interaction.command is not None:
        logger.debug("Command invoked: %s", interaction.command.name)
