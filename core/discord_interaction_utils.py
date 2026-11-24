"""Shared Discord interaction helper utilities.

This module centralizes small cross-cog helpers for command invocation logging
and random emoji selection.
"""

import asyncio
import logging
import secrets
from collections.abc import Sequence
from http import HTTPStatus

import aiohttp
import aiosqlite
import discord
from discord import Interaction, app_commands

from config import MAX_FILE_SIZE
from core.exceptions import MEDIA_FAILURE_TEXT, MediaError, MediaFailure

error_logger = logging.getLogger(__name__)
NO_MENTIONS = discord.AllowedMentions.none()


async def update_private_status(
    interaction: Interaction, content: str, *, view: discord.ui.View | None = None
) -> discord.InteractionMessage:
    """Edit a response already acknowledged privately by the caller."""
    if interaction.is_expired():
        raise MediaError(MediaFailure.INTERACTION_EXPIRED)
    try:
        async with asyncio.timeout(10):
            return await interaction.edit_original_response(
                content=content,
                view=view,
                allowed_mentions=NO_MENTIONS,
            )
    except (discord.HTTPException, aiohttp.ClientError, OSError) as error:
        raise MediaError(MediaFailure.INTERACTION_EXPIRED) from error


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
    if interaction.is_expired():
        raise MediaError(MediaFailure.INTERACTION_EXPIRED)
    if not isinstance(channel, discord.abc.Messageable) or (
        nsfw and nsfw_context_error(interaction) is not None
    ):
        raise MediaError(MediaFailure.DELIVERY_FORBIDDEN)
    try:
        async with asyncio.timeout(60):
            return await channel.send(
                file=file, allowed_mentions=NO_MENTIONS, nonce=secrets.token_hex(12)
            )
    except (discord.Forbidden, discord.NotFound) as error:
        raise MediaError(MediaFailure.DELIVERY_FORBIDDEN) from error
    except discord.HTTPException as error:
        reason = (
            MediaFailure.DELIVERY_FAILED
            if HTTPStatus.BAD_REQUEST <= error.status < HTTPStatus.INTERNAL_SERVER_ERROR
            else MediaFailure.DELIVERY_UNKNOWN
        )
        raise MediaError(reason) from error
    except (aiohttp.ClientError, OSError) as error:
        raise MediaError(MediaFailure.DELIVERY_UNKNOWN) from error


def nsfw_context_error(interaction: Interaction) -> str | None:
    """Explain why a channel cannot receive restricted media."""
    channel = interaction.channel
    if channel is None or isinstance(channel, (discord.GroupChannel, discord.Thread)):
        return "You are not in channel"
    if not isinstance(channel, discord.DMChannel) and not channel.nsfw:
        return "You are not in an NSFW channel."
    return None


def _command_error_text(error: app_commands.AppCommandError) -> str | None:
    """Select a safe status for an application command failure."""
    cause = (
        error.original if isinstance(error, app_commands.CommandInvokeError) else error
    )
    error_logger.error("Application command failed (%s)", type(cause).__name__)
    if isinstance(error, app_commands.CheckFailure):
        return "You cannot use this command here."
    if isinstance(cause, MediaError):
        if cause.reason is MediaFailure.INTERACTION_EXPIRED:
            return None
        return MEDIA_FAILURE_TEXT[cause.reason]
    if isinstance(cause, aiosqlite.Error):
        return MEDIA_FAILURE_TEXT[MediaFailure.DATABASE_ERROR]
    return "The command could not be completed. Please try again later."


async def report_command_error(
    interaction: Interaction, error: app_commands.AppCommandError
) -> None:
    """Resolve failed command responses without exposing exception details."""
    text = _command_error_text(error)
    if text is None or interaction.is_expired():
        return
    try:
        if interaction.response.is_done():
            if (
                interaction.response.type
                == discord.InteractionResponseType.deferred_channel_message
            ):
                original = await interaction.original_response()
                if original.flags.ephemeral:
                    _ = await update_private_status(interaction, text)
                return
            await interaction.followup.send(
                text, ephemeral=True, allowed_mentions=NO_MENTIONS
            )
        else:
            _ = await interaction.response.send_message(
                text, ephemeral=True, allowed_mentions=NO_MENTIONS
            )
    except (discord.HTTPException, aiohttp.ClientError, OSError, MediaError):
        error_logger.warning(
            "Could not report the command failure; interaction unavailable"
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
