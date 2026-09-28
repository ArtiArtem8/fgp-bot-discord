"""Interactive view components for local content workflows."""

from typing import Literal, Protocol, override

import discord
from discord import Interaction, ui

from core.models import FileRecord


# The view requires only embed formatting from this dependency.
# pylint: disable-next=too-few-public-methods
class FileInfoFormatterProtocol(Protocol):
    """Protocol for objects that can format file info embeds."""

    def format_file_info(self, file_record: FileRecord) -> discord.Embed:
        """Build embed for a given file record."""
        ...


# The view requires only emoji selection from this dependency.
# pylint: disable-next=too-few-public-methods
class EmojiProviderProtocol(Protocol):
    """Protocol for objects that can return random emoji strings."""

    def get_random_emoji(self, guild: discord.Guild | None) -> str:
        """Return random emoji text for a guild context."""
        ...


class FileInfoPresenterProtocol(
    FileInfoFormatterProtocol,
    EmojiProviderProtocol,
    Protocol,
):
    """Protocol combining dependencies for file info pagination view."""


class DecisionView(ui.View):
    """Own a single terminal choice, including clicks queued before stop()."""

    def __init__(self, timeout: float) -> None:
        """Initialize a pending decision with a finite interaction lifetime."""
        super().__init__(timeout=timeout)
        self.choice: bool | Literal["compress", "send"] | None = None

    async def complete(
        self, interaction: Interaction, *, choice: bool | Literal["compress", "send"]
    ) -> None:
        """Claim the decision before awaiting Discord and remove its controls."""
        if self.is_finished():
            _ = await interaction.response.send_message(
                "This operation has already finished.", ephemeral=True
            )
            return
        self.choice = choice
        self.stop()
        if choice is False:
            _ = await interaction.response.edit_message(
                content=f"{interaction.user.mention} Operation cancelled", view=None
            )
        else:
            _ = await interaction.response.edit_message(view=None)


class CompressionConfirmationView(DecisionView):
    """Confirm compression of a newly uploaded file."""

    def __init__(self, file_record: FileRecord, timeout: float) -> None:
        """Keep the pending source file and decision lifetime."""
        super().__init__(timeout)
        self.file_record: FileRecord = file_record

    @ui.button(label="Compress", style=discord.ButtonStyle.green)
    async def compress(
        self,
        interaction: Interaction,
        _button: ui.Button["CompressionConfirmationView"],
    ) -> None:
        """Confirm compression exactly once."""
        await self.complete(interaction, choice=True)

    @ui.button(label="Cancel", style=discord.ButtonStyle.red)
    async def cancel(
        self,
        interaction: Interaction,
        _button: ui.Button["CompressionConfirmationView"],
    ) -> None:
        """Cancel the pending upload."""
        await self.complete(interaction, choice=False)


class SendingConfirmationView(DecisionView):
    """Confirm an attempt to send an oversized file."""

    @ui.button(label="Try to send", style=discord.ButtonStyle.green)
    async def send(
        self, interaction: Interaction, _button: ui.Button["SendingConfirmationView"]
    ) -> None:
        """Confirm sending exactly once."""
        await self.complete(interaction, choice=True)

    @ui.button(label="Cancel", style=discord.ButtonStyle.red)
    async def cancel(
        self, interaction: Interaction, _button: ui.Button["SendingConfirmationView"]
    ) -> None:
        """Cancel the pending delivery."""
        await self.complete(interaction, choice=False)


class CompressionOptionView(DecisionView):
    """Choose compression, direct sending, or cancellation."""

    def __init__(self, timeout: float, file_record: FileRecord) -> None:
        """Keep the selected source file and decision lifetime."""
        super().__init__(timeout)
        self.file_record: FileRecord = file_record

    @ui.button(label="Try to Compress", style=discord.ButtonStyle.green)
    async def compress(
        self, interaction: Interaction, _button: ui.Button["CompressionOptionView"]
    ) -> None:
        """Choose compression exactly once."""
        await self.complete(interaction, choice="compress")

    @ui.button(label="Send Anyway", style=discord.ButtonStyle.blurple)
    async def send_anyway(
        self, interaction: Interaction, _button: ui.Button["CompressionOptionView"]
    ) -> None:
        """Choose direct delivery exactly once."""
        await self.complete(interaction, choice="send")

    @ui.button(label="Cancel", style=discord.ButtonStyle.red)
    async def cancel(
        self, interaction: Interaction, _button: ui.Button["CompressionOptionView"]
    ) -> None:
        """Cancel the pending delivery."""
        await self.complete(interaction, choice=False)


class FileInfoPaginationView(ui.View):
    """A view for paginating through multiple file info results."""

    def __init__(
        self,
        records: list[FileRecord],
        presenter: FileInfoPresenterProtocol,
        timeout: float = 120,
    ) -> None:
        """Initialize pagination view.

        :param list[FileRecord] records: File records to paginate.
        :param FileInfoPresenterProtocol presenter: Presenter for embed + emoji.
        :param float timeout: Timeout in seconds.
        """
        super().__init__(timeout=timeout)
        if not records:
            msg = "Pagination requires at least one file record"
            raise ValueError(msg)
        self.records: list[FileRecord] = records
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
        _ = embed.add_field(name="", value=emoji)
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
