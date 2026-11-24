"""One-shot choices on an initiator's private status panel."""

import asyncio
from typing import override

import aiohttp
import discord

from core.discord_interaction_utils import NO_MENTIONS
from core.models.enums import MediaChoice


class DecisionButton(discord.ui.Button["DecisionView"]):
    """Submit a typed choice to the owning view."""

    def __init__(self, choice: MediaChoice, label: str) -> None:
        """Label and style the choice."""
        style = discord.ButtonStyle.secondary
        if choice is MediaChoice.CANCEL:
            style = discord.ButtonStyle.danger
        elif choice is MediaChoice.COMPRESS:
            style = discord.ButtonStyle.success
        super().__init__(label=label, style=style)
        self.choice: MediaChoice = choice

    @override
    async def callback(self, interaction: discord.Interaction) -> None:
        """Forward the click to the owning decision."""
        if self.view is not None:
            await self.view.complete(interaction, self.choice)


class DecisionView(discord.ui.View):
    """Accept a single actor's choice through a finite private interaction."""

    def __init__(
        self,
        actor_id: int,
        *choices: MediaChoice,
        timeout: float = 90,
        compress_label: str = MediaChoice.COMPRESS.value,
    ) -> None:
        """Expose only choices this operation can honor."""
        super().__init__(timeout=timeout)
        self.actor_id: int = actor_id
        self.choice: MediaChoice | None = None
        for choice in choices:
            label = compress_label if choice is MediaChoice.COMPRESS else choice.value
            _ = self.add_item(DecisionButton(choice, label))

    @override
    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        """Reject clicks by anyone other than the initiating user."""
        if interaction.user.id == self.actor_id:
            return True
        await self._reject(
            interaction, "Only the command author can use these controls."
        )
        return False

    async def complete(
        self, interaction: discord.Interaction, choice: MediaChoice
    ) -> None:
        """Claim the choice before acknowledging the component interaction."""
        if not await self.interaction_check(interaction):
            return
        if self.is_finished() or self.choice is not None or interaction.is_expired():
            await self._reject(interaction, "This operation has already finished.")
            return
        self.choice = choice
        try:
            async with asyncio.timeout(3):
                _ = await interaction.response.defer()
        except (discord.HTTPException, aiohttp.ClientError, OSError):
            # The command owns the panel and handles its own subsequent edits.
            pass
        finally:
            self.stop()

    @staticmethod
    async def _reject(interaction: discord.Interaction, text: str) -> None:
        """Acknowledge a rejected click without editing the owner's panel."""
        try:
            _ = await interaction.response.send_message(
                text, ephemeral=True, allowed_mentions=NO_MENTIONS
            )
        except (discord.HTTPException, aiohttp.ClientError, OSError):
            return
