"""Encode bounded sets of JPEG and PNG candidates in memory."""

import asyncio
import struct
from collections.abc import Generator
from contextlib import contextmanager
from io import BytesIO
from pathlib import Path
from shutil import copyfileobj
from typing import cast

from PIL import (
    Image,
    ImageChops,
    ImageOps,
    PngImagePlugin,
    UnidentifiedImageError,
    features,
)

from utils.media.errors import PreparationError, PreparationFailure
from utils.media.files import discard_output, reserve_output_async
from utils.media.limits import media_work_slot
from utils.task_utils import finish_owned_task

MAX_IMAGE_PIXELS = 40_000_000

_SCALES = (1.0, 0.8, 0.64, 0.45, 0.25)
_PNG_GRAYSCALE = frozenset({"1", "L", "I", "I;16", "I;16B", "LA"})
_PNG_MAX_GAMMA = (2**32 - 1) / 100_000
_PNG_CHROMATICITY_FIELDS = 8
_PNG_SRGB_INTENTS = range(4)
_PNG_SMALL_SCALE = 0.5
_GOOD_JPEG_QUALITY = 50
_LOW_JPEG_QUALITY = 10
_TOP_JPEG_QUALITY = 95
_JPEG_COMPARISON_SIDE = 1024
_JPEG_NEIGHBOR_MARGIN = 1.05
_JPEG_SCALE_ERROR_RATIO = 0.9
_PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
_PNG_SAMPLE_DEPTH_INDEX = 24
_PNG_COLOR_TYPE_INDEX = 25
_PNG_HIGH_DEPTH = 16
_PNG_MULTICHANNEL_TYPES = frozenset({2, 4, 6})


@contextmanager
def _scaled(image: Image.Image, scale: float) -> Generator[Image.Image]:
    size = (max(1, int(image.width * scale)), max(1, int(image.height * scale)))
    if size == image.size:
        yield image
        return
    # Keep grayscale color keys exact upon resizing.
    resampling = (
        Image.Resampling.NEAREST
        if "transparency" in image.info
        else Image.Resampling.LANCZOS
    )
    # Pillow's resize signature includes an untyped array-like alternative.
    with image.resize(size, resampling) as candidate:  # pyright: ignore[reportUnknownMemberType]
        yield candidate


def _jpeg_bytes(image: Image.Image, quality: int, profile: bytes | None) -> bytes:
    with BytesIO() as output:
        image.save(
            output,
            "JPEG",
            quality=quality,
            optimize=True,
            progressive=True,
            icc_profile=profile,
        )
        return output.getvalue()


def _search_jpeg(
    image: Image.Image, target: int, qualities: tuple[int, int], profile: bytes | None
) -> tuple[bool, bytes]:
    floor, high_quality = qualities
    best = _jpeg_bytes(image, floor, profile)
    if target < len(best) <= target * _JPEG_NEIGHBOR_MARGIN:
        # Encoded byte size can fluctuate even between adjacent quality levels.
        neighbor = _jpeg_bytes(image, floor + 1, profile)
        if len(neighbor) < len(best):
            best, floor = neighbor, floor + 1
        del neighbor
    if len(best) > target:
        return False, best

    high = _jpeg_bytes(image, high_quality, profile)
    if len(high) <= target:
        return True, high
    del high
    checked = {floor, high_quality}
    lower, upper = floor + 1, high_quality - 1
    while lower <= upper:
        quality = (lower + upper) // 2
        data = _jpeg_bytes(image, quality, profile)
        checked.add(quality)
        if len(data) <= target:
            best, lower = data, quality + 1
        else:
            upper = quality - 1
        del data
    # Check nearby qualities the binary search may have skipped.
    for quality in range(lower, min(lower + 3, high_quality)):
        if quality not in checked:
            data = _jpeg_bytes(image, quality, profile)
            if len(data) <= target:
                best = data
            del data
    return True, best


def _jpeg_candidate(image: Image.Image, target: int, profile: bytes | None) -> bytes:
    quality_range = (_GOOD_JPEG_QUALITY, _TOP_JPEG_QUALITY)
    fits, smallest = _search_jpeg(image, target, quality_range, profile)
    if fits:
        return smallest

    full_fits, full = _search_jpeg(
        image, target, (_LOW_JPEG_QUALITY, _GOOD_JPEG_QUALITY - 1), profile
    )
    smallest = min(smallest, full, key=len)
    for scale in _SCALES[1:]:
        with _scaled(image, scale) as current:
            fits, data = _search_jpeg(current, target, quality_range, profile)
        if fits:
            return _closer_jpeg(image, full, data) if full_fits else data
        smallest = min(smallest, data, key=len)
        del data
    if full_fits:
        return full
    with _scaled(image, _SCALES[-1]) as current:
        _, data = _search_jpeg(
            current, target, (_LOW_JPEG_QUALITY, _TOP_JPEG_QUALITY), profile
        )
    return min(smallest, data, key=len)


def _closer_jpeg(original: Image.Image, full: bytes, reduced: bytes) -> bytes:
    """Keep the candidate with less luma error when viewed on the same canvas."""
    scale = min(1.0, _JPEG_COMPARISON_SIDE / max(original.size))
    with _scaled(original, scale) as preview, preview.convert("L") as reference:
        full_error = _jpeg_luma_error(full, reference)
        reduced_error = _jpeg_luma_error(reduced, reference)
    # Preserve fine detail at the original resolution when the errors are close.
    return reduced if reduced_error < full_error * _JPEG_SCALE_ERROR_RATIO else full


def _jpeg_luma_error(data: bytes, reference: Image.Image) -> int:
    with (
        BytesIO(data) as stream,
        Image.open(stream) as candidate,
        # Pillow also accepts an untyped array as the resize size.
        candidate.resize(reference.size, Image.Resampling.LANCZOS) as scaled,  # pyright: ignore[reportUnknownMemberType]
        scaled.convert("L") as luma,
        ImageChops.difference(luma, reference) as difference,
    ):
        return sum(
            value * value * count for value, count in enumerate(difference.histogram())
        )


def _jpeg(image: Image.Image, target: int) -> bytes:
    raw_profile: object = image.info.get("icc_profile")
    profile = raw_profile if isinstance(raw_profile, bytes) else None
    if image.mode in {"RGB", "L"} and "transparency" not in image.info:
        return _jpeg_candidate(image, target, profile)
    if image.mode == "CMYK" and profile is not None:
        # Preserve the CMYK samples together with their embedded color space.
        return _jpeg_candidate(image, target, profile)
    if image.has_transparency_data:
        grayscale = image.mode in {"1", "L", "LA"}
        mode = "L" if grayscale else "RGB"
        with (
            image.convert("LA" if grayscale else "RGBA") as transparent,
            transparent.getchannel("A") as alpha,
            Image.new(mode, image.size, "white") as matte,
        ):
            matte.paste(transparent, mask=alpha)
            return _jpeg_candidate(matte, target, profile)
    with image.convert("RGB") as rgb:
        return _jpeg_candidate(rgb, target, profile if image.mode == "P" else None)


def _png_color_chunks(image: Image.Image) -> PngImagePlugin.PngInfo:
    """Keep the PNG color space alongside unmodified or RGB-compatible samples."""
    metadata = PngImagePlugin.PngInfo()
    gamma: object = image.info.get("gamma")
    if isinstance(gamma, (int, float)) and 0 < gamma <= _PNG_MAX_GAMMA:
        metadata.add(b"gAMA", struct.pack(">I", round(gamma * 100_000)))
    intent: object = image.info.get("srgb")
    if isinstance(intent, int) and intent in _PNG_SRGB_INTENTS:
        metadata.add(b"sRGB", bytes([intent]))
    chromaticity: object = image.info.get("chromaticity")
    if isinstance(chromaticity, tuple):
        coordinates = cast("tuple[object, ...]", chromaticity)
        values = [
            round(value * 100_000)
            for value in coordinates
            if isinstance(value, (int, float)) and 0 <= value <= 1
        ]
        if len(values) == len(coordinates) == _PNG_CHROMATICITY_FIELDS:
            metadata.add(b"cHRM", struct.pack(">8I", *values))
    return metadata


def _png_bytes(image: Image.Image, metadata: PngImagePlugin.PngInfo) -> bytes:
    with BytesIO() as output:
        image.save(output, "PNG", optimize=True, pnginfo=metadata, exif=None)
        return output.getvalue()


def _palette_png(
    image: Image.Image, metadata: PngImagePlugin.PngInfo, colors: int
) -> bytes:
    method = (
        Image.Quantize.FASTOCTREE if image.mode == "RGBA" else Image.Quantize.MEDIANCUT
    )
    with image.quantize(colors=colors, method=method) as quantized:
        return _png_bytes(quantized, metadata)


@contextmanager
def _png_color(image: Image.Image) -> Generator[Image.Image]:
    mode = "RGBA" if image.has_transparency_data else "RGB"
    if image.mode in _PNG_GRAYSCALE or image.mode == mode:
        yield image
        return
    with image.convert(mode) as color:
        # convert() materializes color-key transparency in the alpha channel.
        if "transparency" in color.info:
            del color.info["transparency"]
        yield color


def _png(image: Image.Image, target: int) -> bytes:
    metadata = _png_color_chunks(image)
    smallest = _png_bytes(image, metadata)
    if len(smallest) <= target:
        return smallest
    with _png_color(image) as color:
        for scale in _SCALES:
            with _scaled(color, scale) as current:
                data = _png_at_scale(current, metadata, scale, target)
            if data is None:
                continue
            if len(data) <= target:
                return data
            smallest = min(smallest, data, key=len)
            del data
    return smallest


def _png_at_scale(
    image: Image.Image,
    metadata: PngImagePlugin.PngInfo,
    scale: float,
    target: int,
) -> bytes | None:
    smallest = _png_bytes(image, metadata) if scale != 1 else None
    if smallest is not None and len(smallest) <= target:
        return smallest
    if image.mode in {"RGB", "RGBA"}:
        colors = (256, 128) if scale > _PNG_SMALL_SCALE else (128, 64)
        for count in colors:
            data = _palette_png(image, metadata, count)
            if len(data) <= target:
                return data
            if smallest is None or len(data) < len(smallest):
                smallest = data
            del data
    return smallest


def _webp(image: Image.Image, target: int) -> bytes:
    """Try lossless and bounded lossy WebP candidates while preserving alpha."""
    with image.convert("RGBA") as rgba:
        smallest = b""
        for scale in _SCALES:
            with _scaled(rgba, scale) as candidate:
                for quality in (None, 85, 65, 45, 25):
                    with BytesIO() as buffer:
                        candidate.save(
                            buffer,
                            "WEBP",
                            lossless=quality is None,
                            quality=80 if quality is None else quality,
                        )
                        data = buffer.getvalue()
                    if len(data) <= target:
                        return data
                    if not smallest or len(data) < len(smallest):
                        smallest = data
        return smallest


def compress_pillow(
    input_path: Path, output: Path, target_size: int, max_pixels: int
) -> None:
    """Orient pixels, encode bounded candidates, and write only the chosen file."""
    with input_path.open("rb") as source, Image.open(source) as original:
        if original.width * original.height > max_pixels:
            msg = "Image exceeds the supported pixel count"
            raise PreparationError(PreparationFailure.IMAGE_PIXEL_LIMIT, msg)
        if getattr(original, "is_animated", False):
            msg = f"Animated {original.format} compression is not supported"
            raise PreparationError(PreparationFailure.UNSUPPORTED_ANIMATION, msg)
        try:
            _ = original.load()
        except OSError as error:
            raise PreparationError(PreparationFailure.INVALID_MEDIA) from error
        is_jpeg = input_path.suffix.lower() in {".jpg", ".jpeg"}
        if not is_jpeg and original.format == "PNG":
            _ = source.seek(0)
            header = source.read(_PNG_COLOR_TYPE_INDEX + 1)
            if (
                _pillow_reduces_png_precision(header)
                and input_path.stat().st_size <= target_size
            ):
                _ = original.load()
                _ = source.seek(0)
                with output.open("wb") as destination:
                    copyfileobj(source, destination)
                return
        ImageOps.exif_transpose(original, in_place=True)
        if is_jpeg:
            result = _jpeg(original, target_size)
        elif input_path.suffix.lower() == ".webp":
            result = _webp(original, target_size)
        else:
            result = _png(original, target_size)
    _ = output.write_bytes(result)


def _pillow_reduces_png_precision(header: bytes) -> bool:
    """Pillow decodes multi-channel 16-bit PNG samples as 8-bit samples."""
    return (
        len(header) > _PNG_COLOR_TYPE_INDEX
        and header.startswith(_PNG_SIGNATURE)
        and header[_PNG_SAMPLE_DEPTH_INDEX] == _PNG_HIGH_DEPTH
        and header[_PNG_COLOR_TYPE_INDEX] in _PNG_MULTICHANNEL_TYPES
    )


def _compress_pillow(input_path: Path, output: Path, target_size: int) -> None:
    """Own Pillow images and all blocking conversion work within one worker."""
    try:
        compress_pillow(input_path, output, target_size, MAX_IMAGE_PIXELS)
    except UnidentifiedImageError as error:
        raise PreparationError(PreparationFailure.INVALID_MEDIA) from error
    except Image.DecompressionBombError as error:
        raise PreparationError(PreparationFailure.IMAGE_PIXEL_LIMIT) from error


async def compress_static_image(
    input_path: Path, target_size: int, *, output_dir: Path | None = None
) -> Path:
    """Encode with Pillow and wait for its worker before cleaning up on failure."""
    async with media_work_slot():
        if input_path.suffix.lower() == ".webp" and features.check("webp") is not True:
            raise PreparationError(PreparationFailure.ENCODER_UNAVAILABLE)
        output = await reserve_output_async(input_path, input_path.suffix, output_dir)
        worker = asyncio.create_task(
            asyncio.to_thread(_compress_pillow, input_path, output, target_size)
        )
        try:
            await finish_owned_task(worker)
        except BaseException:
            await discard_output(output)
            raise
        return output
