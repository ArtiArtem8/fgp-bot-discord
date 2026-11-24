"""Share encoder capacity and a total deadline across local and remote media."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from weakref import WeakKeyDictionary

ENCODER_CONCURRENCY = 2
ENCODING_DEADLINE = 300.0
_SLOTS: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = (
    WeakKeyDictionary()
)
_OWNER: ContextVar[asyncio.Task[object] | None] = ContextVar(
    "media_slot_owner", default=None
)


@asynccontextmanager
async def media_work_slot() -> AsyncGenerator[None]:
    """Bound queueing plus all encoding attempts, including both video passes."""
    loop = asyncio.get_running_loop()
    owner = asyncio.current_task(loop)
    if owner is not None and _OWNER.get() is owner:
        yield
        return
    semaphore = _SLOTS.setdefault(loop, asyncio.Semaphore(ENCODER_CONCURRENCY))
    async with asyncio.timeout(ENCODING_DEADLINE), semaphore:
        token = _OWNER.set(owner)
        try:
            yield
        finally:
            _OWNER.reset(token)
