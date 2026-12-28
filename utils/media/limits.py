"""Share encoder capacity and a total deadline across local and remote media."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from weakref import WeakValueDictionary

ENCODER_CONCURRENCY = 2
ENCODING_DEADLINE = 3_600.0
MEDIA_PREPARATION_DEADLINE = ENCODING_DEADLINE + 540.0
# Once a caller waits on a semaphore, the semaphore keeps a reference to its loop.
_SLOTS: WeakValueDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = (
    WeakValueDictionary()
)


@asynccontextmanager
async def media_work_slot() -> AsyncGenerator[None]:
    """Bound queueing plus all encoding attempts, including both video passes."""
    loop = asyncio.get_running_loop()
    semaphore = _SLOTS.get(loop)
    if semaphore is None:
        semaphore = asyncio.Semaphore(ENCODER_CONCURRENCY)
        _SLOTS[loop] = semaphore
    async with asyncio.timeout(ENCODING_DEADLINE), semaphore:
        yield
