"""Bounded, process-local history of successful media sends per channel."""

import asyncio
from collections import OrderedDict
from weakref import WeakValueDictionary


class RecentMedia:
    """Keep recent channel/hash pairs and serialize selection and sends per chat."""

    def __init__(self, capacity: int = 10_000) -> None:
        """Limit total retained sends across channels to a positive capacity."""
        if capacity <= 0:
            msg = "Media history capacity must be positive"
            raise ValueError(msg)
        self._capacity: int = capacity
        self._sent: OrderedDict[tuple[int, str], None] = OrderedDict()
        self._locks: WeakValueDictionary[int, asyncio.Lock] = WeakValueDictionary()

    def lock_for(self, channel_id: int) -> asyncio.Lock:
        """Return the lock covering selection, upload, and accounting in a chat."""
        return self._locks.setdefault(channel_id, asyncio.Lock())

    def contains(self, channel_id: int, media_hash: str) -> bool:
        """Check successful sends only; failed or cancelled uploads remain eligible."""
        return (channel_id, media_hash) in self._sent

    def remember(self, channel_id: int, media_hash: str) -> None:
        """Record a successful send, evicting the oldest history entry if full."""
        key = (channel_id, media_hash)
        self._sent[key] = None
        self._sent.move_to_end(key)
        if len(self._sent) > self._capacity:
            _ = self._sent.popitem(last=False)
