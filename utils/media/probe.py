"""Validate the stream metadata needed by the video encoder."""

import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from utils.media.errors import PreparationError, PreparationFailure
from utils.media.process import run_media_command

PROBE_ENTRIES = (
    "format=duration:stream=index,codec_type,width,height,duration,"
    "avg_frame_rate,r_frame_rate,bit_rate:"
    "stream_disposition=default,attached_pic,timed_thumbnails"
)
_MAX_INTEGER_DIGITS = 16


@dataclass(frozen=True, slots=True)
class VideoSource:
    """Selected FFmpeg input streams and their usable encoding metadata."""

    duration: float
    width: int
    height: int
    fps: float | None
    video_index: int
    audio_index: int | None
    audio_bps: int | None


def _fields(value: object) -> dict[object, object]:
    # Read-only use of JSON objects whose values still need validation.
    return cast("dict[object, object]", value) if isinstance(value, dict) else {}


def _integer(value: object) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if (
        isinstance(value, str)
        and len(value) <= _MAX_INTEGER_DIGITS
        and value.isascii()
        and value.isdecimal()
    ):
        return int(value)
    return None


def _positive(value: object) -> float | None:
    if isinstance(value, (str, float, int)) and not isinstance(value, bool):
        try:
            number = float(value)
        except (ValueError, OverflowError):
            return None
        if math.isfinite(number) and number > 0:
            return number
    return None


def _rate(value: object) -> float | None:
    if isinstance(value, str):
        numerator, _, denominator = value.partition("/")
        frames, seconds = _integer(numerator), _integer(denominator)
        if frames is not None and seconds is not None and frames > 0 and seconds > 0:
            return frames / seconds
    return None


def _select_stream(entries: list[object], codec_type: str) -> dict[object, object]:
    first: dict[object, object] = {}
    for entry in entries:
        stream = _fields(entry)
        if stream.get("codec_type") != codec_type:
            continue
        index = _integer(stream.get("index"))
        if index is None or index < 0:
            continue
        disposition = _fields(stream.get("disposition"))
        if codec_type == "video" and not _is_motion_stream(stream, disposition):
            continue
        if disposition.get("default") == 1:
            return stream
        if not first:
            first = stream
    return first


def _is_motion_stream(
    stream: dict[object, object],
    disposition: dict[object, object],
) -> bool:
    width, height = _integer(stream.get("width")), _integer(stream.get("height"))
    return (
        min(width or 0, height or 0) > 0
        and disposition.get("attached_pic") != 1
        and disposition.get("timed_thumbnails") != 1
    )


def parse_video_source(output: bytes) -> VideoSource:
    """Select video and audio by disposition, then validate fields for encoding."""
    data = cast("object", json.loads(output))
    fields = _fields(data)
    entries = fields.get("streams")
    streams = cast("list[object]", entries) if isinstance(entries, list) else []
    video = _select_stream(streams, "video")
    audio = _select_stream(streams, "audio")
    index = _integer(video.get("index"))
    width, height = _integer(video.get("width")), _integer(video.get("height"))
    if index is None or width is None or height is None or min(width, height) < 1:
        msg = "Could not find a usable video stream with dimensions"
        raise ValueError(msg)
    duration = _positive(video.get("duration"))
    audio_duration = _positive(audio.get("duration"))
    if duration is not None and (not audio or audio_duration is not None):
        duration = max(duration, audio_duration or 0)
    else:
        duration = _positive(_fields(fields.get("format")).get("duration"))
    if duration is None:
        msg = "Could not find a finite positive video duration"
        raise ValueError(msg)
    audio_bps = _integer(audio.get("bit_rate"))
    return VideoSource(
        duration,
        width,
        height,
        _rate(video.get("avg_frame_rate")) or _rate(video.get("r_frame_rate")),
        index,
        _integer(audio.get("index")),
        audio_bps if audio_bps is not None and audio_bps > 0 else None,
    )


async def probe_video(source: Path) -> VideoSource:
    """Run FFprobe and validate the selected source streams."""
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
