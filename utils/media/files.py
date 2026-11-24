"""Reserve, measure and publish owned encoder output files."""

import asyncio
from pathlib import Path

from utils import get_file_size
from utils.task_utils import finish_owned_task


def _reserve_output(source: Path, suffix: str, output_dir: Path | None = None) -> Path:
    """Reserve output without overwriting data, optionally away from its source."""
    counter = 1
    while True:
        tail = "" if counter == 1 else f"_{counter}"
        output = (
            output_dir or source.parent
        ) / f"{source.stem}_compressed{tail}{suffix}"
        try:
            with output.open("xb"):
                return output
        except FileExistsError:
            counter += 1


async def reserve_output_async(
    source: Path, suffix: str, output_dir: Path | None = None
) -> Path:
    """Retain ownership of a worker-created file if its caller is cancelled."""
    reservation = asyncio.create_task(
        asyncio.to_thread(_reserve_output, source, suffix, output_dir)
    )
    try:
        return await finish_owned_task(reservation)
    except asyncio.CancelledError:
        if not reservation.cancelled() and reservation.exception() is None:
            await discard_output(reservation.result())
        raise


async def discard_output(output: Path) -> None:
    """Wait for removal even if cancellation repeats during cleanup."""
    await finish_owned_task(
        asyncio.create_task(asyncio.to_thread(output.unlink, missing_ok=True))
    )


async def publish_candidate(candidate: Path, output: Path) -> None:
    """Finish the atomic same-filesystem move before releasing either path."""
    _ = await finish_owned_task(
        asyncio.create_task(asyncio.to_thread(candidate.replace, output))
    )


async def candidate_size(candidate: Path) -> int:
    """Measure an encoder candidate and reject empty output."""
    size = await get_file_size(candidate)
    if size <= 0:
        msg = "Media tool produced an empty output"
        raise RuntimeError(msg)
    return size
