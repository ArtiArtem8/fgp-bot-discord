"""Personal context controls for FGP AI in Discord."""

from __future__ import annotations

import contextlib
from dataclasses import replace
from typing import TYPE_CHECKING, Literal, override

import discord

if TYPE_CHECKING:
    from collections.abc import Callable

    from .settings import ContextOptions

type ContextSource = Literal["dialogue", "channel", "guild", "vision"]


class ContextToggleButton(discord.ui.Button["ContextSettingsView"]):
    """Toggle one setting through the supported Discord component callback."""

    def __init__(self, source: ContextSource) -> None:
        """Bind the toggle to one context source."""
        super().__init__(style=discord.ButtonStyle.secondary)
        self.source: ContextSource = source

    @override
    async def callback(self, interaction: discord.Interaction) -> None:
        if self.view is None:
            return
        # interaction_check is also enforced here for direct callback invocations.
        if not await self.view.interaction_check(interaction):
            return
        options = self.view.get_options()
        match self.source:
            case "dialogue":
                options = replace(options, dialogue=not options.dialogue)
            case "channel":
                options = replace(options, channel=not options.channel)
            case "guild":
                options = replace(options, guild=not options.guild)
            case "vision":
                options = replace(options, vision=not options.vision)
        self.view.set_options(options)
        self.view.refresh()
        _ = await interaction.response.edit_message(
            content=self.view.description(), view=self.view
        )


class ContextSettingsView(discord.ui.View):
    """Show personal switches; unrelated users cannot modify them."""

    def __init__(
        self,
        actor_id: int,
        get_options: Callable[[], ContextOptions],
        set_options: Callable[[ContextOptions], None],
        *,
        guild_available: bool,
    ) -> None:
        """Bind controls to the author and their per-channel preferences."""
        super().__init__(timeout=300)
        self.actor_id: int = actor_id
        self.get_options: Callable[[], ContextOptions] = get_options
        self.set_options: Callable[[ContextOptions], None] = set_options
        self.message: discord.Message | None = None
        for source in ("dialogue", "channel", "guild", "vision"):
            button = ContextToggleButton(source)
            button.disabled = source == "guild" and not guild_available
            _ = self.add_item(button)
        self.refresh()

    @staticmethod
    def description() -> str:
        """Explain the scope and lifetime of these switches."""
        return (
            "Настройки ФГП для вас в этом чате. Действуют до перезапуска бота.\n"
            "Диалог — обращения и ответы бота. "
            "Чат — последние 14 сообщений за 30 минут.\n"
            "Сервер — до 14 сообщений из других общедоступных каналов за 30 минут, "
            "полученных после запуска бота. Закрытые каналы исключены.\n"
            "Картинки — вложения текущего обращения и цитируемого сообщения.\n"
            "`ФГП без контекста: вопрос` отключает историю для одного запроса."
        )

    def refresh(self) -> None:
        """Render the latest values, including changes through another panel."""
        options = self.get_options()
        states: dict[ContextSource, tuple[str, bool]] = {
            "dialogue": ("Диалог", options.dialogue),
            "channel": ("Чат", options.channel),
            "guild": ("Сервер", options.guild),
            "vision": ("Vision", options.vision),
        }
        for item in self.children:
            if isinstance(item, ContextToggleButton):
                label, enabled = states[item.source]
                item.label = f"{label}: {'вкл' if enabled else 'выкл'}"
                item.style = (
                    discord.ButtonStyle.success
                    if enabled
                    else discord.ButtonStyle.secondary
                )

    @override
    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if self.is_finished():
            _ = await interaction.response.send_message(
                "Панель устарела. Отправьте `ФГП настройки` ещё раз.", ephemeral=True
            )
            return False
        if interaction.user.id == self.actor_id:
            return True
        _ = await interaction.response.send_message(
            "Это настройки другого пользователя.", ephemeral=True
        )
        return False

    @override
    async def on_timeout(self) -> None:
        if self.message is not None:
            with contextlib.suppress(discord.HTTPException):
                _ = await self.message.edit(view=None)
