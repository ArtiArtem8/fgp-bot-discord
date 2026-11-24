"""Interactive view components for local content workflows."""

from collections.abc import Sequence
from typing import Protocol, override

import discord
from discord import Interaction, ui

from core.models import FileRecord


class FileInfoPresenterProtocol(Protocol):
    """Formatting and emoji selection required by file-info pagination."""

    def format_file_info(self, file_record: FileRecord) -> discord.Embed:
        """Build embed for a given file record."""
        ...

    def get_random_emoji(self, guild: discord.Guild | None) -> str:
        """Return random emoji text for a guild context."""
        ...


class FileInfoPaginationView(ui.View):
    """A view for paginating through multiple file info results."""

    def __init__(
        self,
        records: Sequence[FileRecord],
        presenter: FileInfoPresenterProtocol,
        timeout: float = 120,
    ) -> None:
        """Initialize pagination view.

        :param records: File records; membership is snapshotted for pagination.
        :param FileInfoPresenterProtocol presenter: Presenter for embed + emoji.
        :param float timeout: Timeout in seconds.
        """
        super().__init__(timeout=timeout)
        if not records:
            msg = "Pagination requires at least one file record"
            raise ValueError(msg)
        self.records: tuple[FileRecord, ...] = tuple(records)
        self.presenter: FileInfoPresenterProtocol = presenter
        self.current_index: int = 0

    def get_current_embed(self, interaction: Interaction) -> discord.Embed:
        """Get embed for current record index.

        :param Interaction interaction: Interaction context for guild emoji selection.
        :return discord.Embed: Current page embed.
        """
        current_index = self.current_index % len(self.records)
        current_record = self.records[current_index]
        embed = self.presenter.format_file_info(current_record)
        pagination_info = f" | Page {current_index + 1}/{len(self.records)}"
        emoji = self.presenter.get_random_emoji(interaction.guild)
        _ = embed.add_field(name=" ", value=emoji)
        _ = embed.set_footer(text=(embed.footer.text or "") + pagination_info)
        return embed

    @ui.button(label="Prev", style=discord.ButtonStyle.blurple)
    async def previous_button(
        self,
        interaction: Interaction,
        _button: ui.Button["FileInfoPaginationView"],
    ) -> None:
        """Navigate to previous record."""
        self.current_index -= 1
        embed = self.get_current_embed(interaction)
        _ = await interaction.response.edit_message(embed=embed)

    @ui.button(label="Next", style=discord.ButtonStyle.blurple)
    async def next_button(
        self,
        interaction: Interaction,
        _button: ui.Button["FileInfoPaginationView"],
    ) -> None:
        """Navigate to next record."""
        self.current_index += 1
        embed = self.get_current_embed(interaction)
        _ = await interaction.response.edit_message(embed=embed)

    @ui.button(label="Stop", style=discord.ButtonStyle.red)
    async def stop_button(
        self,
        interaction: Interaction,
        _button: ui.Button["FileInfoPaginationView"],
    ) -> None:
        """Stop pagination and remove interaction controls."""
        embed = self.get_current_embed(interaction)
        _ = await interaction.response.edit_message(embed=embed, view=None)
        self.stop()

    @override
    async def on_timeout(self) -> None:
        """Disable all button controls when the view times out."""
        for item in self.children:
            if isinstance(item, ui.Button):
                item.disabled = True
