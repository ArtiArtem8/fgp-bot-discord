"""Shared Discord interaction helper utilities.

This module centralizes small cross-cog helpers for command invocation logging
and random emoji selection.
"""

import logging
import secrets
from collections.abc import Sequence

import discord
from discord import Interaction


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
    channel = interaction.channel
    if channel is None or isinstance(channel, discord.DMChannel):
        channel_name = "DM"
    else:
        channel_name = getattr(channel, "name", "unknown")

    logger.debug(
        "%(user_name)s#%(user_discriminator)s called command %(command_name)s "
        "in channel %(channel_name)s of guild %(guild_name)s",
        {
            "user_name": interaction.user.name,
            "user_discriminator": interaction.user.discriminator,
            "command_name": interaction.command.name if interaction.command else "",
            "channel_name": channel_name,
            "guild_name": interaction.guild if interaction.guild else "N/A",
        },
    )
