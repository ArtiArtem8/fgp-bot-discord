"""Bounded media conversion with explicit ownership of temporary outputs."""

import asyncio
import contextlib
import logging
import math
import os
import tempfile
from asyncio.subprocess import Process
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from PIL import Image, UnidentifiedImageError, features

from utils import get_file_size
from utils.media.errors import PreparationError, PreparationFailure
from utils.media.formats import MEDIA_SUFFIXES, VIDEO_SUFFIXES, video_container
from utils.media.image import compress_pillow as _render_static_image
from utils.media.limits import ENCODING_DEADLINE, media_work_slot
from utils.media.probe import PROBE_ENTRIES, VideoSource, parse_video_source
from utils.task_utils import finish_owned_task

logger = logging.getLogger(__name__)
MAX_IMAGE_PIXELS = 40_000_000
_MIN_VIDEO_RATE = 1_000
_VIDEO_ALIASES = {
    "h264": "libx264",
    "h265": "libx265",
    "hevc": "libx265",
    "vp8": "libvpx",
    "vp9": "libvpx-vp9",
    "av1": "libaom-av1",
}
_AUDIO_ALIASES = {"opus": "libopus", "vorbis": "libvorbis", "mp3": "libmp3lame"}
_WEBM_VIDEO = frozenset({"libvpx", "libvpx-vp9", "libaom-av1"})
_WEBM_AUDIO = frozenset({"libopus", "libvorbis"})
_MOV_VIDEO = frozenset({"libx264", "libx265"})
_MOV_AUDIO = frozenset({"aac", "libfdk_aac", "libmp3lame"})
_MP4_VIDEO = _MOV_VIDEO | {"libvpx-vp9", "libaom-av1"}
_MP4_AUDIO = _MOV_AUDIO | {"libopus"}
_CONTAINER_CODECS = {
    "mp4": (_MP4_VIDEO, _MP4_AUDIO, "libx264", "aac"),
    "mov": (_MOV_VIDEO, _MOV_AUDIO, "libx264", "aac"),
    "webm": (_WEBM_VIDEO, _WEBM_AUDIO, "libvpx-vp9", "libopus"),
    "mkv": (_MP4_VIDEO | _WEBM_VIDEO, _MP4_AUDIO | _WEBM_AUDIO, "libx264", "aac"),
    "avi": (frozenset({"libx264"}), frozenset({"aac", "libmp3lame"}), "libx264", "aac"),
}
_GIF_PROFILES: tuple[tuple[int, int, float], ...] = (
    (256, 20, 1),
    (128, 35, 1),
    (64, 50, 1),
    (128, 35, 0.8),
    (96, 45, 0.65),
    (64, 60, 0.5),
)


@dataclass(frozen=True, slots=True)
class VideoEncoding:
    """Optional overrides for an output container and its video and audio codecs."""

    container: str | None = None
    video_codec: str | None = None
    audio_codec: str | None = None


_DEFAULT_VIDEO_ENCODING = VideoEncoding()


async def encode_delivery_candidate(
    source: Path,
    target_size: int,
    *,
    output_dir: Path | None = None,
    gif_to_mp4: bool = False,
) -> Path:
    """Prepare an owned candidate using delivery formats and typed failures."""
    suffix = source.suffix.lower()
    try:
        _ = await get_file_size(source)
    except FileNotFoundError as error:
        raise PreparationError(PreparationFailure.SOURCE_MISSING) from error
    if suffix not in MEDIA_SUFFIXES:
        raise PreparationError(
            PreparationFailure.UNSUPPORTED_FORMAT, f"Unsupported file type: {suffix}"
        )
    try:
        if suffix in VIDEO_SUFFIXES or (suffix == ".gif" and gif_to_mp4):
            return await compress_video(
                source,
                target_size,
                encoding=VideoEncoding(container=video_container(suffix)),
                output_dir=output_dir,
            )
        return await compress_image(source, target_size, output_dir=output_dir)
    except TimeoutError as error:
        raise PreparationError(PreparationFailure.COMPRESSION_TIMEOUT) from error
    except RuntimeError as error:
        raise PreparationError(PreparationFailure.ENCODING_FAILED) from error


async def run_media_command(
    command: Sequence[str],
    deadline_seconds: float | None = ENCODING_DEADLINE,
    *,
    cwd: Path | None = None,
) -> bytes:
    """Run a media tool, reaping the child on timeout, cancellation, or failure.

    :param command: Executable and arguments, passed without a shell.
    :param deadline_seconds: Override for the finite default timeout. Compression
        operations already have a deadline covering the queue and all subprocesses.
    :param cwd: Private working directory for tools that write relative files.
    :return: Standard output on success.
    :raises RuntimeError: If the tool exits unsuccessfully.
    """
    timeout = ENCODING_DEADLINE if deadline_seconds is None else deadline_seconds
    if not math.isfinite(timeout):
        msg = "Media command timeout must be finite"
        raise ValueError(msg)
    process: Process | None = None
    communication: asyncio.Task[tuple[bytes, bytes]] | None = None
    startup = asyncio.create_task(
        asyncio.create_subprocess_exec(
            *command,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=cwd,
        )
    )
    try:
        async with asyncio.timeout(timeout):
            process = await finish_owned_task(startup)
            communication = asyncio.create_task(process.communicate())
            stdout, _stderr = await asyncio.shield(communication)
    except FileNotFoundError as error:
        raise PreparationError(PreparationFailure.ENCODER_UNAVAILABLE) from error
    except BaseException:
        if process is None and not startup.cancelled() and startup.exception() is None:
            process = startup.result()
        if process is not None:
            await _reap_media_process(process, communication)
        raise
    if process.returncode != 0:
        logger.warning(
            "Media tool %s exited with status %s",
            Path(command[0]).name,
            process.returncode,
        )
        msg = f"{Path(command[0]).name} failed (exit {process.returncode})"
        raise RuntimeError(msg)
    return stdout


async def _reap_media_process(
    process: Process,
    communication: asyncio.Task[tuple[bytes, bytes]] | None,
) -> None:
    """Kill an owned child and wait for its pipes, including after late startup."""
    if process.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            process.kill()
    _ = await finish_owned_task(
        communication or asyncio.create_task(process.communicate())
    )


def allocate_bitrates(
    target_size: int,
    duration: float,
    *,
    has_audio: bool = True,
    source_audio_bps: int | None = None,
) -> tuple[float, float]:
    """Allocate a video-first budget without rounding either stream up."""
    if not math.isfinite(duration) or duration <= 0:
        msg = "duration must be finite and positive"
        raise ValueError(msg)
    if target_size <= 0:
        msg = "target_size must be positive"
        raise ValueError(msg)
    budget = target_size * 8 / duration
    if not math.isfinite(budget):
        msg = "bitrate budget must be finite"
        raise ValueError(msg)
    if not has_audio:
        return budget, 0
    ceiling = 128_000
    if source_audio_bps is not None and source_audio_bps > 0:
        ceiling = min(ceiling, source_audio_bps)
    audio = min(ceiling, max(24_000, budget * 0.15), budget * 0.25)
    return budget - audio, audio


def _video_encoding(encoding: VideoEncoding) -> tuple[str, str, str]:
    """Resolve compatible defaults while respecting explicitly supported codecs."""
    video_name = (encoding.video_codec or "libx264").lower()
    audio_name = (encoding.audio_codec or "aac").lower()
    video = _VIDEO_ALIASES.get(video_name, video_name)
    audio = _AUDIO_ALIASES.get(audio_name, audio_name)
    container = (
        encoding.container or ("webm" if video in _WEBM_VIDEO else "mp4")
    ).lower()
    if container not in _CONTAINER_CODECS:
        msg = f"Unsupported output container: {container}"
        raise ValueError(msg)
    video_codecs, audio_codecs, default_video, default_audio = _CONTAINER_CODECS[
        container
    ]
    return (
        container,
        video if video in video_codecs else default_video,
        audio if audio in audio_codecs else default_audio,
    )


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


async def _reserve_output_async(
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
            await _discard_output(reservation.result())
        raise


async def _discard_output(output: Path) -> None:
    """Wait for removal even if cancellation repeats during cleanup."""
    await finish_owned_task(
        asyncio.create_task(asyncio.to_thread(output.unlink, missing_ok=True))
    )


async def _publish_candidate(candidate: Path, output: Path) -> None:
    """Finish the atomic same-filesystem move before releasing either path."""
    _ = await finish_owned_task(
        asyncio.create_task(asyncio.to_thread(candidate.replace, output))
    )


async def compress_video(
    original_path: Path,
    target_size: int,
    *,
    encoding: VideoEncoding = _DEFAULT_VIDEO_ENCODING,
    output_dir: Path | None = None,
) -> Path:
    """Encode to budget, returning the smallest completed output if none fits."""
    if target_size <= 0:
        msg = "target_size must be positive"
        raise ValueError(msg)
    output: Path | None = None
    keep = False
    try:
        try:
            async with media_work_slot():
                codecs = _video_encoding(encoding)
                source = await asyncio.to_thread(original_path.absolute)
                metadata = await _probe_video(source)
                output = await _reserve_output_async(
                    original_path, f".{codecs[0]}", output_dir
                )
                await _try_video_sizes(source, metadata, codecs, output, target_size)
        except TimeoutError:
            if output is None or await get_file_size(output) == 0:
                raise
        keep = True
        return output
    finally:
        if output is not None and not keep:
            await _discard_output(output)


async def _probe_video(source: Path) -> VideoSource:
    try:
        metadata = await run_media_command(
            [
                "ffprobe",
                "-v",
                "error",
                "-show_entries",
                PROBE_ENTRIES,
                "-of",
                "json",
                str(source),
            ]
        )
    except RuntimeError as error:
        raise PreparationError(PreparationFailure.INVALID_MEDIA) from error
    try:
        return parse_video_source(metadata)
    except ValueError as error:
        raise PreparationError(PreparationFailure.INVALID_MEDIA, str(error)) from error


async def _try_video_sizes(
    source: Path,
    metadata: VideoSource,
    codecs: tuple[str, str, str],
    output: Path,
    target_size: int,
) -> None:
    """Publish the first complete encode before attempting a size correction."""
    parent = await asyncio.to_thread(output.parent.absolute)
    with tempfile.TemporaryDirectory(dir=parent) as directory:
        work_dir = Path(directory)
        budget = max(1, target_size * 95 // 100)
        first = work_dir / "first"
        size = await _video_attempt(source, first, metadata, codecs, budget)
        await _publish_candidate(first, output)
        if size <= target_size:
            return
        corrected_budget = budget * target_size * 95 // (size * 100)
        if corrected_budget < 1:
            return
        second = work_dir / "second"
        try:
            corrected_size = await _video_attempt(
                source, second, metadata, codecs, corrected_budget
            )
        except (OSError, RuntimeError, ValueError) as error:
            logger.warning("Video size correction failed (%s)", type(error).__name__)
            return
        if corrected_size < size:
            await _publish_candidate(second, output)


def _video_filter(metadata: VideoSource, video: str, video_bps: int) -> str:
    """Scale the autorotated frame without upscaling, retaining display aspect ratio."""
    # The scale filter adjusts SAR when the coded dimensions are rounded.
    cap = max(metadata.width, metadata.height)
    fps = min(max(metadata.fps or 30, 24), 60)
    codec_factor = {"libvpx": 0.85, "libvpx-vp9": 1.2, "libx265": 1.2}.get(video, 1)
    effective_bps = video_bps * 30 / fps * codec_factor
    for threshold, max_side in ((500_000, 854), (1_500_000, 1280), (4_000_000, 1920)):
        if effective_bps < threshold:
            cap = min(cap, max_side)
            break
    factor = f"min(1,{cap}/max(iw,ih))"
    return (
        f"scale=w='max(2,trunc(iw*{factor}/2)*2)':"
        f"h='max(2,trunc(ih*{factor}/2)*2)':flags=lanczos"
    )


def _pass_options(video: str, pass_number: int) -> list[str]:
    if video == "libx265":
        return ["-x265-params", f"pass={pass_number}:stats=x265.log:log-level=error"]
    options = ["-pass", str(pass_number), "-passlogfile", "pass"]
    if video == "libvpx-vp9":
        options.extend(["-cpu-used", "4" if pass_number == 1 else "2"])
    return options


def _video_options(
    metadata: VideoSource, container: str, video: str, rate: int
) -> list[str]:
    options = [
        "-map",
        f"0:{metadata.video_index}",
        "-c:v",
        video,
        "-b:v",
        str(rate),
        "-vf",
        _video_filter(metadata, video, rate),
        "-pix_fmt",
        "yuv420p",
    ]
    if container == "avi":
        options.extend(["-fps_mode", "cfr", "-r", f"{min(metadata.fps or 30, 60):.6g}"])
    else:
        options.extend(["-fps_mode", "vfr"])
    if video in _MOV_VIDEO:
        options.extend(["-preset", "medium"])
    if video == "libvpx-vp9":
        options.extend(["-row-mt", "1", "-deadline", "good"])
    return options


async def _video_attempt(
    source: Path,
    candidate: Path,
    metadata: VideoSource,
    codecs: tuple[str, str, str],
    budget: int,
) -> int:
    container, video, audio = codecs
    video_bps, audio_bps = allocate_bitrates(
        budget,
        metadata.duration,
        has_audio=metadata.audio_index is not None,
        source_audio_bps=metadata.audio_bps,
    )
    if int(video_bps) < _MIN_VIDEO_RATE:
        msg = "Video size budget is below the supported encoding bitrate"
        raise PreparationError(PreparationFailure.INSUFFICIENT_BUDGET, msg)
    common = [
        "ffmpeg",
        "-v",
        "error",
        "-y",
        "-i",
        str(source),
        *_video_options(metadata, container, video, int(video_bps)),
    ]
    audio_options = ["-an"]
    if metadata.audio_index is not None and int(audio_bps) > 0:
        audio_options = [
            "-map",
            f"0:{metadata.audio_index}",
            "-c:a",
            audio,
            "-b:a",
            str(int(audio_bps)),
        ]
    mux_options = ["-movflags", "+faststart"] if container in {"mp4", "mov"} else []
    _ = await run_media_command(
        [*common, *_pass_options(video, 1), "-an", "-f", "null", os.devnull],
        cwd=candidate.parent,
    )
    _ = await run_media_command(
        [
            *common,
            *_pass_options(video, 2),
            *audio_options,
            *mux_options,
            "-f",
            "matroska" if container == "mkv" else container,
            str(candidate),
        ],
        cwd=candidate.parent,
    )
    return await _candidate_size(candidate)


async def _candidate_size(candidate: Path) -> int:
    size = await get_file_size(candidate)
    if size <= 0:
        msg = "Media tool produced an empty output"
        raise RuntimeError(msg)
    return size


async def compress_image(
    input_path: Path, target_size: int, *, output_dir: Path | None = None
) -> Path:
    """Compress a supported image; callers enforce the final upload limit."""
    async with media_work_slot():
        return await _encode_image(input_path, target_size, output_dir=output_dir)


async def _encode_image(
    input_path: Path, target_size: int, *, output_dir: Path | None = None
) -> Path:
    """Dispatch image formats within one budget for every attempt."""
    if target_size <= 0:
        msg = "target_size must be positive"
        raise ValueError(msg)
    suffix = input_path.suffix.lower()
    if suffix == ".gif":
        return await compress_gif(input_path, target_size, output_dir=output_dir)
    if suffix in {".jpg", ".jpeg"}:
        return await compress_jpeg(input_path, target_size, output_dir=output_dir)
    if suffix == ".png":
        return await compress_png(input_path, target_size, output_dir=output_dir)
    if suffix == ".webp":
        if features.check("webp") is not True:
            raise PreparationError(PreparationFailure.ENCODER_UNAVAILABLE)
        return await _compress_static_image(
            input_path, target_size, output_dir=output_dir
        )
    msg = f"Unsupported file type: {suffix}"
    raise ValueError(msg)


async def compress_gif(
    input_path: Path, target_size: int, *, output_dir: Path | None = None
) -> Path:
    """Try lossless then bounded quality profiles; fall back to the smallest GIF."""
    async with media_work_slot():
        return await _encode_gif(input_path, target_size, output_dir=output_dir)


async def _encode_gif(
    input_path: Path,
    target_size: int,
    *,
    output_dir: Path | None,
) -> Path:
    output = await _reserve_output_async(input_path, input_path.suffix, output_dir)
    try:
        with tempfile.TemporaryDirectory(dir=output.parent) as work_dir:
            winner = await _try_gif_profiles(input_path, Path(work_dir), target_size)
            await _publish_candidate(winner, output)
    except BaseException:
        await _discard_output(output)
        raise
    return output


async def _try_gif_profiles(source: Path, work_dir: Path, target_size: int) -> Path:
    command = ["gifsicle", "--optimize=3", "-Okeep-empty", "--no-ignore-errors"]
    lossless = work_dir / "lossless.gif"
    input_name = str(await asyncio.to_thread(source.absolute))
    _ = await run_media_command([*command, input_name, "-o", str(lossless)])
    winner, smallest = lossless, await _candidate_size(lossless)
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
            size = await _candidate_size(candidate)
        except (OSError, RuntimeError):
            logger.warning("GIF profile %d failed", index)
            continue
        if size <= target_size:
            return candidate
        if size < smallest:
            winner, smallest = candidate, size
    return winner


def _compress_pillow(input_path: Path, output: Path, target_size: int) -> None:
    """Own Pillow images and all blocking conversion work within one worker."""
    try:
        _render_static_image(input_path, output, target_size, MAX_IMAGE_PIXELS)
    except UnidentifiedImageError as error:
        raise PreparationError(PreparationFailure.INVALID_MEDIA) from error
    except Image.DecompressionBombError as error:
        raise PreparationError(PreparationFailure.IMAGE_PIXEL_LIMIT) from error


async def _compress_static_image(
    input_path: Path, target_size: int, *, output_dir: Path | None = None
) -> Path:
    """Wait for the worker before deleting its output on cancellation."""
    output = await _reserve_output_async(input_path, input_path.suffix, output_dir)
    worker = asyncio.create_task(
        asyncio.to_thread(_compress_pillow, input_path, output, target_size)
    )
    try:
        await finish_owned_task(worker)
    except BaseException:
        await _discard_output(output)
        raise
    return output


async def compress_jpeg(
    input_path: Path, target_size: int, *, output_dir: Path | None = None
) -> Path:
    """Compress JPEG off the event loop, preferring usable detail and resolution."""
    async with media_work_slot():
        return await _compress_static_image(
            input_path, target_size, output_dir=output_dir
        )


async def compress_png(
    input_path: Path, target_size: int, *, output_dir: Path | None = None
) -> Path:
    """Compress PNG off the event loop with deterministically closed images."""
    async with media_work_slot():
        return await _compress_static_image(
            input_path, target_size, output_dir=output_dir
        )
