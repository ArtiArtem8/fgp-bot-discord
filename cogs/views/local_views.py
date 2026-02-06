"""Interactive view components for local content workflows."""

from typing import Literal, Protocol, override

import discord
from discord import Interaction, ui

from core.models import FileRecord


class FileInfoFormatterProtocol(Protocol):
    """Protocol for objects that can format file info embeds."""

    def format_file_info(self, file_record: FileRecord) -> discord.Embed:
        """Build embed for a given file record."""
        ...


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


class CompressionConfirmationView(ui.View):
    """A view for confirming whether to compress a file that exceeds size limit."""

    def __init__(self, file_record: FileRecord, timeout: float) -> None:
        """Initialize the view with source record and timeout.

        :param FileRecord file_record: The oversized source file metadata.
        :param float timeout: Timeout in seconds.
        """
        super().__init__(timeout=timeout)
        self.file_record = file_record
        self.choice: bool | None = None

    @ui.button(label="Compress", style=discord.ButtonStyle.green)
    async def compress(
        self,
        interaction: Interaction,  # noqa: ARG002
        button: ui.Button["CompressionConfirmationView"],  # noqa: ARG002
    ) -> None:
        """Handle compress confirmation action."""
        self.choice = True
        self.stop()

    @ui.button(label="Cancel", style=discord.ButtonStyle.red)
    async def cancel(
        self,
        interaction: Interaction,
        button: ui.Button["CompressionConfirmationView"],  # noqa: ARG002
    ) -> None:
        """Handle cancel action."""
        await interaction.response.edit_message(
            content=f"{interaction.user.mention} Operation cancelled",
            view=None,
        )
        self.choice = False
        self.stop()

    @override
    async def on_timeout(self) -> None:
        """Mark selection as timed out."""
        self.choice = None


class SendingConfirmationView(ui.View):
    """A view for confirming whether to attempt sending an oversized file."""

    def __init__(self, timeout: float) -> None:
        """Initialize the view with timeout.

        :param float timeout: Timeout in seconds.
        """
        super().__init__(timeout=timeout)
        self.choice: bool | None = None

    @ui.button(label="Try to send", style=discord.ButtonStyle.green)
    async def send(
        self,
        interaction: Interaction,  # noqa: ARG002
        button: ui.Button["SendingConfirmationView"],  # noqa: ARG002
    ) -> None:
        """Handle send confirmation action."""
        self.choice = True
        self.stop()

    @ui.button(label="Cancel", style=discord.ButtonStyle.red)
    async def cancel(
        self,
        interaction: Interaction,  # noqa: ARG002
        button: ui.Button["SendingConfirmationView"],  # noqa: ARG002
    ) -> None:
        """Handle cancel action."""
        self.choice = False
        self.stop()

    @override
    async def on_timeout(self) -> None:
        """Mark selection as timed out."""
        self.choice = None


class CompressionOptionView(ui.View):
    """A view for choosing compression or direct sending for an oversized file."""

    def __init__(self, timeout: float, file_record: FileRecord) -> None:
        """Initialize the view with timeout and source file metadata.

        :param float timeout: Timeout in seconds.
        :param FileRecord file_record: File metadata for target file.
        """
        super().__init__(timeout=timeout)
        self.file_record = file_record
        self._choice: bool | Literal["compress", "send"] | None = None

    @property
    def choice(self) -> bool | Literal["compress", "send"] | None:
        """Return selected action state."""
        return self._choice

    @ui.button(label="Try to Compress", style=discord.ButtonStyle.green)
    async def compress(
        self,
        interaction: Interaction,
        button: ui.Button["CompressionOptionView"],  # noqa: ARG002
    ) -> None:
        """Choose compression path."""
        await interaction.response.defer()
        self._choice = "compress"
        self.stop()

    @ui.button(label="Send Anyway", style=discord.ButtonStyle.blurple)
    async def send_anyway(
        self,
        interaction: Interaction,
        button: ui.Button["CompressionOptionView"],  # noqa: ARG002
    ) -> None:
        """Choose direct send path."""
        await interaction.response.defer()
        self._choice = "send"
        self.stop()

    @ui.button(label="Cancel", style=discord.ButtonStyle.red)
    async def cancel(
        self,
        interaction: Interaction,
        button: ui.Button["CompressionOptionView"],  # noqa: ARG002
    ) -> None:
        """Cancel the operation."""
        await interaction.response.defer()
        self._choice = False
        self.stop()

    @override
    async def on_timeout(self) -> None:
        """Mark selection as timed out."""
        self._choice = None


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
        self.records = records
        self.presenter = presenter
        self.current_index = 0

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
        embed.add_field(name="", value=emoji)
        embed.set_footer(text=(embed.footer.text or "") + pagination_info)
        return embed

    @ui.button(label="Prev", style=discord.ButtonStyle.blurple)
    async def previous_button(
        self,
        interaction: Interaction,
        button: ui.Button["FileInfoPaginationView"],  # noqa: ARG002
    ) -> None:
        """Navigate to previous record."""
        self.current_index -= 1
        embed = self.get_current_embed(interaction)
        await interaction.response.edit_message(embed=embed)

    @ui.button(label="Next", style=discord.ButtonStyle.blurple)
    async def next_button(
        self,
        interaction: Interaction,
        button: ui.Button["FileInfoPaginationView"],  # noqa: ARG002
    ) -> None:
        """Navigate to next record."""
        self.current_index += 1
        embed = self.get_current_embed(interaction)
        await interaction.response.edit_message(embed=embed)

    @ui.button(label="Stop", style=discord.ButtonStyle.red)
    async def stop_button(
        self,
        interaction: Interaction,
        button: ui.Button["FileInfoPaginationView"],  # noqa: ARG002
    ) -> None:
        """Stop pagination and remove interaction controls."""
        embed = self.get_current_embed(interaction)
        await interaction.response.edit_message(embed=embed, view=None)
        self.stop()

    @override
    async def on_timeout(self) -> None:
        """Disable all button controls when the view times out."""
        for item in self.children:
            if isinstance(item, ui.Button):
                item.disabled = True
