"""Bounded media conversion with explicit ownership of temporary outputs."""

import asyncio
import contextlib
import logging
import math
import os
import tempfile
from collections.abc import Sequence
from pathlib import Path

from PIL import Image, ImageOps

from utils import get_file_size
from utils.media_limits import media_work_slot
from utils.task_utils import finish_owned_task

logger = logging.getLogger(__name__)
MEDIA_TIMEOUT = 300.0
MAX_IMAGE_PIXELS = 40_000_000
WEBM_VIDEO_CODECS = frozenset({"libvpx-vp9", "vp9", "libaom-av1", "av1", "vp8"})
WEBM_AUDIO_CODECS = frozenset({"libopus", "opus", "vorbis"})


async def run_media_command(
    command: Sequence[str], deadline_seconds: float = MEDIA_TIMEOUT
) -> bytes:
    """Run a media tool, reaping the child on timeout, cancellation, or failure.

    :param command: Executable and arguments, passed without a shell.
    :param deadline_seconds: Maximum runtime in seconds.
    :return: Standard output on success.
    :raises RuntimeError: If the tool exits unsuccessfully.
    """
    process = await asyncio.create_subprocess_exec(
        *command,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    communication = asyncio.create_task(process.communicate())
    try:
        stdout, stderr = await asyncio.wait_for(
            asyncio.shield(communication), deadline_seconds
        )
    except BaseException:
        if process.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                process.kill()
        _ = await finish_owned_task(communication)
        raise
    if process.returncode != 0:
        detail = stderr.decode(errors="replace")
        msg = f"{command[0]} failed ({process.returncode}): {detail}"
        raise RuntimeError(msg)
    return stdout


async def get_video_duration(file_path: Path) -> float | None:
    """Return finite positive duration, or None for invalid media."""
    try:
        output = await run_media_command(
            [
                "ffprobe",
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "default=noprint_wrappers=1:nokey=1",
                str(file_path),
            ]
        )
        duration = float(output.strip())
    except (RuntimeError, ValueError):
        logger.exception("Could not read duration for %s", file_path)
        return None
    return duration if math.isfinite(duration) and duration > 0 else None


def allocate_bitrates(target_size: int, duration: float) -> tuple[float, float]:
    """Allocate video/audio bits per second within a positive size budget."""
    if not math.isfinite(duration) or duration <= 0:
        msg = "duration must be finite and positive"
        raise ValueError(msg)
    if target_size <= 0:
        msg = "target_size must be positive"
        raise ValueError(msg)
    budget = target_size * 8 / duration
    video_minimum, audio_minimum, audio_standard = 10_000, 8_000, 128_000
    if budget >= video_minimum + audio_standard:
        return budget - audio_standard, float(audio_standard)
    if budget >= video_minimum + audio_minimum:
        return float(video_minimum), budget - video_minimum
    minimum = video_minimum + audio_minimum
    return budget * video_minimum / minimum, budget * audio_minimum / minimum


def _video_encoding(
    container: str | None,
    video: str | None,
    audio: str | None,
) -> tuple[str, str, str]:
    """Resolve compatible defaults while respecting explicitly supported codecs."""
    effective_video = video or "libx264"
    effective_audio = audio or "aac"
    effective_container = (
        container or ("webm" if effective_video in WEBM_VIDEO_CODECS else "mp4")
    ).lower()
    if effective_container not in {"mp4", "webm", "mkv", "avi", "mov"}:
        msg = f"Unsupported output container: {effective_container}"
        raise ValueError(msg)
    if effective_container == "webm":
        if effective_video not in WEBM_VIDEO_CODECS:
            effective_video = "libvpx-vp9"
        if effective_audio not in WEBM_AUDIO_CODECS:
            effective_audio = "libopus"
    elif effective_container == "mp4":
        if effective_video not in {"libx264", "libx265", "h264", "h265"} and not (
            video is not None and video in WEBM_VIDEO_CODECS
        ):
            effective_video = "libx264"
        effective_audio = audio if audio in WEBM_AUDIO_CODECS else "aac"
    return effective_container, effective_video, effective_audio


def _reserve_output(source: Path, suffix: str) -> Path:
    """Exclusively reserve an output beside its source without overwriting data."""
    counter = 1
    while True:
        tail = "" if counter == 1 else f"_{counter}"
        output = source.with_name(f"{source.stem}_compressed{tail}{suffix}")
        try:
            with output.open("xb"):
                return output
        except FileExistsError:
            counter += 1


async def _reserve_output_async(source: Path, suffix: str) -> Path:
    """Retain ownership of a worker-created file if its caller is cancelled."""
    reservation = asyncio.create_task(
        asyncio.to_thread(_reserve_output, source, suffix)
    )
    try:
        return await finish_owned_task(reservation)
    except asyncio.CancelledError:
        if not reservation.cancelled() and reservation.exception() is None:
            await asyncio.to_thread(reservation.result().unlink, missing_ok=True)
        raise


async def compress_video(
    original_path: Path,
    target_size: int,
    output_container: str | None = None,
    video_codec: str | None = None,
    audio_codec: str | None = None,
) -> Path:
    """Encode two video passes, retaining only a successfully completed output."""
    async with media_work_slot():
        return await _encode_video(
            original_path, target_size, output_container, video_codec, audio_codec
        )


async def _encode_video(
    original_path: Path,
    target_size: int,
    output_container: str | None,
    video_codec: str | None,
    audio_codec: str | None,
) -> Path:
    """Run both passes within the caller's shared capacity and total deadline."""
    duration = await get_video_duration(original_path)
    if duration is None:
        msg = f"Could not get duration for {original_path}"
        raise ValueError(msg)
    video_bps, audio_bps = allocate_bitrates(int(target_size * 0.95), duration)
    container, video, audio = _video_encoding(
        output_container, video_codec, audio_codec
    )
    output = await _reserve_output_async(original_path, f".{container}")
    try:
        with tempfile.TemporaryDirectory() as work_dir:
            common = [
                "ffmpeg",
                "-v",
                "error",
                "-y",
                "-i",
                str(original_path),
                "-c:v",
                video,
                "-b:v",
                f"{max(int(video_bps / 1000), 10)}k",
                "-fps_mode",
                "cfr",
                "-passlogfile",
                str(Path(work_dir) / "pass"),
            ]
            if video in {"libx264", "libx265"}:
                common.extend(["-preset", "medium"])
            if video in {"libx264", "libvpx-vp9"}:
                common.extend(["-pix_fmt", "yuv420p"])
            _ = await run_media_command(
                [*common, "-pass", "1", "-an", "-f", "null", os.devnull]
            )
            _ = await run_media_command(
                [
                    *common,
                    "-pass",
                    "2",
                    "-c:a",
                    audio,
                    "-b:a",
                    f"{max(int(audio_bps / 1000), 8)}k",
                    "-f",
                    "matroska" if container == "mkv" else container,
                    str(output),
                ]
            )
    except BaseException:
        await asyncio.to_thread(output.unlink, missing_ok=True)
        raise
    return output


async def compress_image(input_path: Path, target_size: int) -> Path:
    """Compress a supported image; callers enforce the final upload limit."""
    async with media_work_slot():
        return await _encode_image(input_path, target_size)


async def _encode_image(input_path: Path, target_size: int) -> Path:
    """Dispatch image formats within one budget for every attempt."""
    if target_size <= 0:
        msg = "target_size must be positive"
        raise ValueError(msg)
    suffix = input_path.suffix.lower()
    if suffix == ".gif":
        return await compress_gif(input_path, target_size)
    if suffix in {".jpg", ".jpeg"}:
        return await compress_jpeg(input_path, target_size)
    if suffix == ".png":
        return await compress_png(input_path, target_size)
    msg = f"Unsupported file type: {suffix}"
    raise ValueError(msg)


async def compress_gif(input_path: Path, target_size: int) -> Path:
    """Try GIF settings in quality order using a private scratch directory."""
    output = await _reserve_output_async(input_path, input_path.suffix)
    try:
        with tempfile.TemporaryDirectory(dir=output.parent) as work_dir:
            candidate = Path(work_dir) / "candidate.gif"
            for colors in (256, 128, 64, 32, 16):
                for lossy in (0, 20, 40, 60, 80, 100):
                    _ = await run_media_command(
                        [
                            "gifsicle",
                            "--optimize",
                            f"--colors={colors}",
                            f"--lossy={lossy}",
                            "-i",
                            str(input_path),
                            "-o",
                            str(candidate),
                        ]
                    )
                    if await get_file_size(candidate) <= target_size:
                        _ = await asyncio.to_thread(candidate.replace, output)
                        return output
            _ = await asyncio.to_thread(candidate.replace, output)
    except BaseException:
        await asyncio.to_thread(output.unlink, missing_ok=True)
        raise
    return output


def _compress_pillow(input_path: Path, output: Path, target_size: int) -> None:
    """Own Pillow images and all blocking conversion work within one worker."""
    with Image.open(input_path) as original:
        if original.width * original.height > MAX_IMAGE_PIXELS:
            msg = "Image exceeds the supported pixel count"
            raise ValueError(msg)
        if getattr(original, "is_animated", False):
            msg = "Animated PNG compression is not supported; original preserved"
            raise ValueError(msg)
        # Apply orientation to pixels before deliberately stripping metadata.
        ImageOps.exif_transpose(original, in_place=True)
        if input_path.suffix.lower() in {".jpg", ".jpeg"}:
            for quality in (75, 65, 55, 45, 35, 25, 15, 10):
                original.save(output, "JPEG", quality=quality, optimize=True)
                if output.stat().st_size <= target_size:
                    return
        else:
            for colors in (256, 128, 64, 32, 16):
                with original.convert(
                    "P", palette=Image.Palette.ADAPTIVE, colors=colors
                ) as converted:
                    converted.save(output, "PNG", optimize=True)
                if output.stat().st_size <= target_size:
                    return


async def _compress_static_image(input_path: Path, target_size: int) -> Path:
    """Wait for the worker before deleting its output on cancellation."""
    output = await _reserve_output_async(input_path, input_path.suffix)
    worker = asyncio.create_task(
        asyncio.to_thread(_compress_pillow, input_path, output, target_size)
    )
    try:
        await finish_owned_task(worker)
    except BaseException:
        await asyncio.to_thread(output.unlink, missing_ok=True)
        raise
    return output


async def compress_jpeg(input_path: Path, target_size: int) -> Path:
    """Compress JPEG off the event loop, including a final quality-10 attempt."""
    return await _compress_static_image(input_path, target_size)


async def compress_png(input_path: Path, target_size: int) -> Path:
    """Compress PNG off the event loop with deterministically closed images."""
    return await _compress_static_image(input_path, target_size)
