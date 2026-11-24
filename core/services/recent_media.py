"""Bounded, process-local history of successful media sends per channel."""

import asyncio
import secrets
from collections import OrderedDict
from collections.abc import Iterable
from weakref import WeakValueDictionary


class RecentMedia:
    """Track successful sends and in-flight reservations on one event loop."""

    def __init__(self, capacity: int = 10_000) -> None:
        """Limit total retained sends across channels to a positive capacity."""
        if capacity <= 0:
            msg = "Media history capacity must be positive"
            raise ValueError(msg)
        self._capacity: int = capacity
        self._sent: OrderedDict[tuple[int, str], int | None] = OrderedDict()
        self._locks: WeakValueDictionary[int, asyncio.Lock] = WeakValueDictionary()
        self._reserved: dict[tuple[int, str], object] = {}

    def lock_for(self, channel_id: int) -> asyncio.Lock:
        """Return the lock covering candidate selection in a chat."""
        return self._locks.setdefault(channel_id, asyncio.Lock())

    def is_reserved(self, channel_id: int, media_hash: str) -> bool:
        """Check whether an active operation owns this candidate."""
        return (channel_id, media_hash) in self._reserved

    def reserve(self, channel_id: int, media_hash: str, owner: object) -> bool:
        """Claim a candidate under the selection lock."""
        key = (channel_id, media_hash)
        if key in self._sent or key in self._reserved:
            return False
        self._reserved[key] = owner
        return True

    def release(self, channel_id: int, media_hash: str, owner: object) -> None:
        """Release only this operation's reservation, including on cancellation."""
        key = (channel_id, media_hash)
        if self._reserved.get(key) is owner:
            del self._reserved[key]

    def confirm(
        self, channel_id: int, media_hash: str, owner: object, *, message_id: int
    ) -> None:
        """Record the send and remove the reservation without yielding."""
        if self._reserved.get((channel_id, media_hash)) is owner:
            self.remember(channel_id, media_hash, message_id=message_id)
            self.release(channel_id, media_hash, owner)

    def contains(self, channel_id: int, media_hash: str) -> bool:
        """Check successful sends only; failed or cancelled uploads remain eligible."""
        return (channel_id, media_hash) in self._sent

    def available(self, channel_id: int, media_hash: str) -> bool:
        """Check whether another request could reserve this file."""
        return not (
            self.contains(channel_id, media_hash)
            or self.is_reserved(channel_id, media_hash)
        )

    async def reserve_random(
        self, channel_id: int, candidates: Iterable[str], owner: object
    ) -> str | None:
        """Pick and reserve one available candidate under the channel lock."""
        async with self.lock_for(channel_id):
            eligible = [key for key in candidates if self.available(channel_id, key)]
            if not eligible:
                return None
            key = secrets.choice(eligible)
            return key if self.reserve(channel_id, key, owner) else None

    def remember(
        self, channel_id: int, media_hash: str, *, message_id: int | None = None
    ) -> None:
        """Record a successful send, evicting the oldest history entry if full."""
        key = (channel_id, media_hash)
        self._sent[key] = message_id
        self._sent.move_to_end(key)
        if len(self._sent) > self._capacity:
            _ = self._sent.popitem(last=False)
