"""Encode GIF candidates with the existing lossless and quality profiles."""

import asyncio
import logging
import tempfile
from pathlib import Path

from utils.media.files import (
    candidate_size,
    discard_output,
    publish_candidate,
    reserve_output_async,
)
from utils.media.limits import media_work_slot
from utils.media.process import run_media_command

logger = logging.getLogger(__name__)


_GIF_PROFILES: tuple[tuple[int, int, float], ...] = (
    (256, 20, 1),
    (128, 35, 1),
    (64, 50, 1),
    (128, 35, 0.8),
    (96, 45, 0.65),
    (64, 60, 0.5),
)


async def compress_gif(
    input_path: Path, target_size: int, *, output_dir: Path | None = None
) -> Path:
    """Try lossless then bounded quality profiles; fall back to the smallest GIF."""
    async with media_work_slot():
        output = await reserve_output_async(input_path, input_path.suffix, output_dir)
        try:
            with tempfile.TemporaryDirectory(dir=output.parent) as work_dir:
                winner = await _try_gif_profiles(
                    input_path, Path(work_dir), target_size
                )
                await publish_candidate(winner, output)
        except BaseException:
            await discard_output(output)
            raise
        return output


async def _try_gif_profiles(source: Path, work_dir: Path, target_size: int) -> Path:
    command = ["gifsicle", "--optimize=3", "-Okeep-empty", "--no-ignore-errors"]
    lossless = work_dir / "lossless.gif"
    input_name = str(await asyncio.to_thread(source.absolute))
    _ = await run_media_command([*command, input_name, "-o", str(lossless)])
    winner, smallest = lossless, await candidate_size(lossless)
    if smallest <= target_size:
        return winner
    for index, (colors, lossy, scale) in enumerate(_GIF_PROFILES):
        candidate = work_dir / f"profile-{index}.gif"
        options = [f"--colors={colors}", f"--lossy={lossy}"]
        if scale < 1:
            options.extend(["--scale", str(scale), "--resize-method", "mix"])
        try:
            _ = await run_media_command(
                [*command, *options, input_name, "-o", str(candidate)]
            )
            size = await candidate_size(candidate)
        except (OSError, RuntimeError):
            logger.warning("GIF profile %d failed", index)
            continue
        if size <= target_size:
            return candidate
        if size < smallest:
            winner, smallest = candidate, size
    return winner
