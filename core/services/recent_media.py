"""Bounded, process-local history of successful media sends per channel."""

import secrets
from collections import OrderedDict
from collections.abc import Iterable
from dataclasses import dataclass
from time import monotonic

_UNCERTAIN_SECONDS = 120


@dataclass(frozen=True, slots=True)
class _ConfirmedSend:
    """Discord message ID and source post ID for a confirmed upload."""

    message_id: int
    post_id: int


class RecentMedia:
    """Track successful sends and in-flight reservations on one event loop."""

    def __init__(self, capacity: int = 10_000) -> None:
        """Limit total retained sends across channels to a positive capacity."""
        if capacity <= 0:
            msg = "Media history capacity must be positive"
            raise ValueError(msg)
        self._capacity: int = capacity
        self._sent: OrderedDict[tuple[int, str], _ConfirmedSend] = OrderedDict()
        self._reserved: dict[tuple[int, str], object] = {}
        self._uncertain: OrderedDict[tuple[int, str], float] = OrderedDict()

    def is_reserved(self, channel_id: int, media_hash: str) -> bool:
        """Check whether an active operation owns this candidate."""
        return (channel_id, media_hash) in self._reserved

    def release(self, channel_id: int, media_hash: str, owner: object) -> None:
        """Release only this operation's reservation, including on cancellation."""
        key = (channel_id, media_hash)
        if self._reserved.get(key) is owner:
            del self._reserved[key]

    def confirm(
        self,
        channel_id: int,
        media_hash: str,
        owner: object,
        *,
        message_id: int,
        post_id: int,
    ) -> None:
        """Replace the caller's reservation with a confirmed send."""
        key = (channel_id, media_hash)
        if self._reserved.get(key) is not owner:
            return
        self._sent[key] = _ConfirmedSend(message_id, post_id)
        del self._reserved[key]
        if len(self._sent) > self._capacity:
            _ = self._sent.popitem(last=False)

    def mark_uncertain(self, channel_id: int, media_hash: str, owner: object) -> None:
        """Temporarily block a candidate when Discord might have accepted its upload."""
        key = (channel_id, media_hash)
        if self._reserved.get(key) is owner:
            self._uncertain[key] = monotonic() + _UNCERTAIN_SECONDS
            self.release(channel_id, media_hash, owner)
            if len(self._uncertain) > self._capacity:
                _ = self._uncertain.popitem(last=False)

    def is_uncertain(self, channel_id: int, media_hash: str) -> bool:
        """Check temporary uncertainty without recording successful delivery."""
        now = monotonic()
        while self._uncertain and next(iter(self._uncertain.values())) <= now:
            _ = self._uncertain.popitem(last=False)
        return (channel_id, media_hash) in self._uncertain

    def contains(self, channel_id: int, media_hash: str) -> bool:
        """Check successful sends only."""
        return (channel_id, media_hash) in self._sent

    def available(self, channel_id: int, media_hash: str) -> bool:
        """Check whether another request could reserve this file."""
        return not (
            self.contains(channel_id, media_hash)
            or self.is_reserved(channel_id, media_hash)
            or self.is_uncertain(channel_id, media_hash)
        )

    def reserve_random(
        self, channel_id: int, candidates: Iterable[str], owner: object
    ) -> str | None:
        """Pick and claim one available candidate without yielding the event loop."""
        eligible = [key for key in candidates if self.available(channel_id, key)]
        if not eligible:
            return None
        key = secrets.choice(eligible)
        self._reserved[channel_id, key] = owner
        return key

    def post_for_message(self, channel_id: int, message_id: int) -> int | None:
        """Look up provenance for a confirmed message in the selected channel."""
        for (sent_channel, _), sent in self._sent.items():
            if sent_channel == channel_id and sent.message_id == message_id:
                return sent.post_id
        return None
