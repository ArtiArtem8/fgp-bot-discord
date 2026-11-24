"""Encode video candidates and allocate bitrate across the selected streams."""

import asyncio
import logging
import math
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

from utils import get_file_size
from utils.media.errors import PreparationError, PreparationFailure
from utils.media.files import (
    candidate_size,
    discard_output,
    publish_candidate,
    reserve_output_async,
)
from utils.media.limits import media_work_slot
from utils.media.probe import VideoSource, probe_video
from utils.media.process import run_media_command

logger = logging.getLogger(__name__)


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


@dataclass(frozen=True, slots=True)
class VideoEncoding:
    """Optional overrides for an output container and its video and audio codecs."""

    container: str | None = None
    video_codec: str | None = None
    audio_codec: str | None = None


_DEFAULT_VIDEO_ENCODING = VideoEncoding()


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
                metadata = await probe_video(source)
                output = await reserve_output_async(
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
            await discard_output(output)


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
        await publish_candidate(first, output)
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
            await publish_candidate(second, output)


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
    return await candidate_size(candidate)
