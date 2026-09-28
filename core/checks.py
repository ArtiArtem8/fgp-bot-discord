"""App command checks for the bot.

This module provides application-command (slash) checks used by the bot.
Currently it exposes is_owner_app, an app_commands.check that verifies
whether the invoking user is the bot owner.
"""

from collections.abc import Callable

from discord import Interaction, app_commands
from discord.ext import commands


def is_owner_app[T]() -> Callable[[T], T]:
    """Slash-command owner check (uses Bot.is_owner)."""

    async def predicate(interaction: Interaction) -> bool:
        bot = interaction.client
        if not isinstance(bot, commands.Bot):
            return False
        # discord.abc.User explicitly lists User and Member as implementations.
        # ty does not yet match their protocol properties; owner-check tests cover it.
        return await bot.is_owner(interaction.user)  # ty: ignore[invalid-argument-type]

    return app_commands.check(predicate)
