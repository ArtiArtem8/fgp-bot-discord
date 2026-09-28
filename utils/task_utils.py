"""Wait for owned work before releasing resources on caller cancellation."""

import asyncio


async def finish_owned_task[T](task: asyncio.Task[T]) -> T:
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
