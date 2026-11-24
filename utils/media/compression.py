"""Prepare a delivery candidate within the configured media budget."""

from pathlib import Path

from utils import get_file_size
from utils.media.errors import PreparationError, PreparationFailure
from utils.media.formats import (
    IMAGE_SUFFIXES,
    MEDIA_SUFFIXES,
    VIDEO_SUFFIXES,
    video_container,
)
from utils.media.gif import compress_gif
from utils.media.image import compress_static_image
from utils.media.video import VideoEncoding, compress_video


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


async def compress_image(
    input_path: Path, target_size: int, *, output_dir: Path | None = None
) -> Path:
    """Compress a supported image; callers enforce the final upload limit."""
    if target_size <= 0:
        msg = "target_size must be positive"
        raise ValueError(msg)
    suffix = input_path.suffix.lower()
    if suffix == ".gif":
        return await compress_gif(input_path, target_size, output_dir=output_dir)
    if suffix not in IMAGE_SUFFIXES:
        msg = f"Unsupported file type: {suffix}"
        raise ValueError(msg)
    return await compress_static_image(input_path, target_size, output_dir=output_dir)
