"""Optional Discord extension for FGP AI."""

from __future__ import annotations

from typing import TYPE_CHECKING

from config import DATA_DIR

from .cog import FGPAICog
from .memory import DialogueMemory
from .settings import AISettings

if TYPE_CHECKING:
    from discord.ext import commands


async def setup(bot: commands.Bot) -> None:
    """Load the extension once, keeping the existing dialogue snapshot."""
    settings = AISettings.from_env()
    memory = DialogueMemory(DATA_DIR / "reshalo_memory.json")
    await memory.load()
    cog = FGPAICog(settings, memory)
    try:
        await bot.add_cog(cog)
    except BaseException:
        await cog.cog_unload()
        raise
