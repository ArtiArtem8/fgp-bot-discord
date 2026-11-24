"""Wait for owned work before releasing resources on caller cancellation."""

import asyncio
from collections.abc import Iterable


async def finish_owned_task[T](task: asyncio.Future[T]) -> T:
    """Wait through caller cancellation, then propagate it after work settles.

    The task retains its own error and cleanup policy. Repeated caller cancellation
    never detaches it from the resource owner.
    """
    cancellation: asyncio.CancelledError | None = None
    while not task.done():
        try:
            _ = await asyncio.shield(task)
        except asyncio.CancelledError as error:
            cancellation = error
        except Exception:
            if cancellation is not None:
                raise cancellation from None
            raise
    if cancellation is not None:
        # Retrieve failures so a cancelled caller never leaves an unobserved task.
        if not task.cancelled():
            _ = task.exception()
        raise cancellation
    return task.result()


async def cancel_owned_tasks(tasks: Iterable[asyncio.Task[object]]) -> None:
    """Cancel and drain a snapshot of owned tasks, excluding the caller."""
    active = tuple(task for task in tasks if task is not asyncio.current_task())
    for task in active:
        _ = task.cancel()
    if active:
        _ = await finish_owned_task(asyncio.gather(*active, return_exceptions=True))
