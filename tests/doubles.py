"""Typed handles for mocked Discord boundaries; assertions use explicit mocks."""

from dataclasses import dataclass, field
from datetime import timedelta
from typing import Protocol
from unittest.mock import AsyncMock, MagicMock

import discord


class CallArguments(Protocol):
    """Read-only call data used by assertions."""

    @property
    def args(self) -> tuple[object, ...]:
        """Return positional arguments from the recorded call."""
        ...

    @property
    def kwargs(self) -> dict[str, object]:
        """Return keyword arguments from the recorded call."""
        ...


class CallHandle(Protocol):
    """The assertion/configuration subset of mocks, without dynamic attributes."""

    side_effect: object
    return_value: object
    call_args: CallArguments | None

    def assert_awaited_once(self) -> None:
        """Require exactly one awaited call."""
        ...

    def assert_not_awaited(self) -> None:
        """Require no awaited calls."""
        ...

    def assert_awaited_once_with(self, *args: object, **kwargs: object) -> None:
        """Require one awaited call with the expected arguments."""
        ...


def double[T](spec: type[T], **attributes: object) -> T:
    """Build a spec-constrained boundary double and check its advertised type.

    MagicMock deliberately implements isinstance through its spec. Callers provide
    concrete return values for operations they exercise; this is not data parsing.
    """
    result: object = MagicMock(spec=spec)
    if spec is discord.Attachment:
        _ = attributes.setdefault("size", 0)
    for name, value in attributes.items():
        setattr(result, name, value)
    if not isinstance(result, spec):
        msg = "Mock does not implement its requested spec"
        raise TypeError(msg)
    return result


@dataclass(slots=True)
# Keep explicit assertion handles for each external Discord operation.
# pylint: disable-next=too-many-instance-attributes
class InteractionHarness:
    """Expose typed interaction data and independent assertion handles."""

    defer: CallHandle = field(default_factory=AsyncMock)
    respond: CallHandle = field(default_factory=AsyncMock)
    followup: CallHandle = field(default_factory=AsyncMock)
    channel_send: CallHandle = field(default_factory=AsyncMock)
    edit_original: CallHandle = field(default_factory=AsyncMock)
    edit_response: CallHandle = field(default_factory=AsyncMock)
    send_modal: CallHandle = field(default_factory=AsyncMock)
    done: CallHandle = field(default_factory=lambda: MagicMock(return_value=False))
    interaction: discord.Interaction = field(init=False)

    def __post_init__(self) -> None:
        """Construct a response-capable NSFW text-channel interaction."""
        self.channel_send.return_value = double(discord.Message, id=789)
        flags = discord.MessageFlags(ephemeral=True)
        message = double(
            discord.InteractionMessage,
            guild=None,
            id=876,
            flags=flags,
        )
        self.edit_original.return_value = message
        channel = double(
            discord.TextChannel, send=self.channel_send, is_nsfw=lambda: True, id=456
        )
        response = double(
            discord.InteractionResponse,
            defer=self.defer,
            send_message=self.respond,
            edit_message=self.edit_response,
            is_done=self.done,
            type=discord.InteractionResponseType.deferred_channel_message,
            send_modal=self.send_modal,
        )
        self.interaction = double(
            discord.Interaction,
            user=double(discord.User, id=123, mention="@tester", bot=False),
            response=response,
            followup=double(discord.Webhook, send=self.followup),
            channel=channel,
            guild=None,
            guild_id=456,
            channel_id=456,
            is_guild_integration=lambda: True,
            app_permissions=discord.Permissions.all(),
            permissions=discord.Permissions.all(),
            extras={},
            edit_original_response=self.edit_original,
            command=None,
            is_expired=lambda: False,
            expires_at=discord.utils.utcnow() + timedelta(minutes=15),
            filesize_limit=10 * 2**20,
            original_response=AsyncMock(return_value=message),
        )
