"""Regressions for real media semantics identified by the source audit."""

import asyncio
import shutil
from pathlib import Path

import pytest
from PIL import Image, ImageOps

from utils import compress_utils, media_limits
from utils.compress_utils import (
    VideoEncoding,
    compress_image,
    compress_video,
    run_media_command,
)


@pytest.mark.native_media
@pytest.mark.parametrize("container", ["mkv", "mp4", "webm"])
async def test_real_video_containers(*, tmp_path: Path, container: str) -> None:
    """Supported suffixes produce streams that the real ffprobe can read."""
    if shutil.which("ffmpeg") is None or shutil.which("ffprobe") is None:
        pytest.skip("FFmpeg and ffprobe are required for native media tests")
    source = tmp_path / "source.mkv"
    _ = await run_media_command(
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=64x48:rate=12",
            "-t",
            "1",
            "-c:v",
            "libx264",
            str(source),
        ]
    )
    output = await compress_video(source, 100_000, encoding=VideoEncoding(container))
    assert output.suffix == f".{container}"
    assert output.stat().st_size > 0
    result = await run_media_command(
        [
            "ffprobe",
            "-v",
            "error",
            "-show_entries",
            "stream=width,height",
            "-of",
            "csv=p=0",
            str(output),
        ]
    )
    assert b"64,48" in result


@pytest.mark.parametrize("orientation", range(1, 9))
async def test_jpeg_orientation(*, tmp_path: Path, orientation: int) -> None:
    """Lossy re-encoding preserves visual orientation while stripping EXIF."""
    source = tmp_path / "oriented.jpg"
    with Image.new("RGB", (80, 40), "red") as image:
        image.paste("blue", (0, 0, 40, 20))
        exif = Image.Exif()
        exif[274] = orientation
        image.save(source, exif=exif)
    output = await compress_image(source, 100_000)
    with (
        Image.open(source) as before,
        Image.open(output) as after,
        ImageOps.exif_transpose(before) as expected,
    ):
        assert after.size == expected.size
        assert after.getexif().get(274, 1) == 1
        for x in (expected.width // 4, 3 * expected.width // 4):
            for y in (expected.height // 4, 3 * expected.height // 4):
                left = expected.getpixel((x, y))
                right = after.getpixel((x, y))
                assert isinstance(left, tuple)
                assert isinstance(right, tuple)
                assert max(abs(a - b) for a, b in zip(left, right, strict=True)) < 25


async def test_apng_is_not_silently_flattened(*, tmp_path: Path) -> None:
    """Unsupported animation leaves the original intact and no output behind."""
    source = tmp_path / "animated.png"
    with (
        Image.new("RGB", (16, 16), "red") as first,
        Image.new("RGB", (16, 16), "blue") as second,
    ):
        first.save(source, save_all=True, append_images=[second], duration=100, loop=0)
    original = source.read_bytes()
    with pytest.raises(ValueError, match="Animated PNG"):
        _ = await compress_image(source, 100_000)
    assert source.read_bytes() == original
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [source]


async def test_encoder_capacity_is_shared(*, monkeypatch: pytest.MonkeyPatch) -> None:
    """Requests share encoder capacity and release it on cancellation."""
    active = 0
    peak = 0
    entered = asyncio.Event()
    release = asyncio.Event()

    async def encode(
        source: Path, _target: int, *, output_dir: Path | None = None
    ) -> Path:
        assert output_dir is None
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        if active == 2:
            entered.set()
        try:
            _ = await release.wait()
            return source
        finally:
            active -= 1

    monkeypatch.setattr(compress_utils, "compress_jpeg", encode)
    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        first = tasks.create_task(compress_image(Path("a.jpg"), 1))
        _ = tasks.create_task(compress_image(Path("b.jpg"), 1))
        _ = await entered.wait()
        _ = tasks.create_task(compress_image(Path("c.jpg"), 1))
        _ = first.cancel()
        release.set()
    assert peak == 2
    assert active == 0


async def test_gif_total_budget_cleans_output(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The overall deadline interrupts the attempt loop and removes its output."""
    source = tmp_path / "source.gif"
    _ = source.write_bytes(b"original")
    cancelled = asyncio.Event()

    async def blocked_command(_command: list[str]) -> bytes:
        try:
            await asyncio.Future[None]()
        finally:
            cancelled.set()
        return b""

    monkeypatch.setattr(media_limits, "ENCODING_DEADLINE", 0.1)
    monkeypatch.setattr(compress_utils, "run_media_command", blocked_command)
    with pytest.raises(TimeoutError):
        _ = await compress_image(source, 1)
    assert cancelled.is_set()
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [source]


async def test_image_pixel_limit(
    *, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pixel ceiling rejects decoding without leaving a reserved output."""
    source = tmp_path / "large.png"
    with Image.new("RGB", (16, 16)) as image:
        image.save(source)
    monkeypatch.setattr(compress_utils, "MAX_IMAGE_PIXELS", 100)
    with pytest.raises(ValueError, match="pixel count"):
        _ = await compress_image(source, 1000)
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [source]
