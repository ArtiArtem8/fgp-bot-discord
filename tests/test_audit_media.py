"""Regressions for real media semantics identified by the source audit."""

import asyncio
import gc
import struct
import weakref
import zlib
from io import BytesIO
from pathlib import Path
from random import Random

import pytest
from PIL import GifImagePlugin, Image, ImageCms, ImageDraw, ImageOps, PngImagePlugin

from tests.media_fixtures import rotation_command, textured_picture
from utils.media import (
    VideoEncoding,
    compress_image,
    compress_video,
    encode_delivery_candidate,
    gif,
    probe,
)
from utils.media import image as image_encoding
from utils.media import limits as media_limits
from utils.media.errors import PreparationError, PreparationFailure
from utils.media.process import run_media_command


@pytest.mark.parametrize("mode", ["lossless", "oversized", "animated"])
async def test_webp_delivery_preserves_transparency_or_refuses_animation(
    *, tmp_path: Path, mode: str
) -> None:
    """WebP encoding preserves alpha and refuses to flatten a multi-frame source."""
    source = tmp_path / "source.webp"
    animated = mode == "animated"
    with (
        Image.new("RGBA", (48, 48), (20, 30, 180, 63)) as first,
        Image.new("RGBA", (48, 48), (180, 30, 20, 200)) as second,
    ):
        first.save(
            source,
            "WEBP",
            lossless=True,
            save_all=animated,
            append_images=[second] if animated else [],
            duration=100,
        )
    original = source.read_bytes()
    if animated:
        with pytest.raises(PreparationError, match="Animated WEBP") as error:
            _ = await encode_delivery_candidate(source, 100_000)
        assert error.value.reason is PreparationFailure.UNSUPPORTED_ANIMATION
        assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [source]
    else:
        target = 1 if mode == "oversized" else 100_000
        output = await encode_delivery_candidate(source, target)
        assert output.suffix == ".webp"
        with Image.open(output) as decoded:
            assert decoded.format == "WEBP"
            with decoded.getchannel("A") as alpha:
                assert alpha.getextrema() == (63, 63)
            if mode == "lossless":
                assert decoded.getpixel((10, 10)) == (20, 30, 180, 63)
    assert source.read_bytes() == original


@pytest.mark.native_media
async def test_explicit_gif_to_mp4_is_decodable(*, tmp_path: Path) -> None:
    """An explicitly requested GIF alternative produces real video frames."""
    source = tmp_path / "animated.gif"
    with (
        Image.new("RGB", (48, 48), "red") as first,
        Image.new("RGB", (48, 48), "green") as second,
    ):
        first.save(
            source,
            save_all=True,
            append_images=[second],
            duration=[180, 240],
            loop=0,
        )
    original = source.read_bytes()
    output = await encode_delivery_candidate(source, 75_000, gif_to_mp4=True)
    assert output.suffix == ".mp4"
    assert output.stat().st_size <= 75_000
    frames = await run_media_command(
        [
            "ffmpeg",
            "-v",
            "error",
            "-i",
            str(output),
            "-f",
            "framemd5",
            "-",
        ]
    )
    assert len([row for row in frames.splitlines() if row.startswith(b"0,")]) >= 2
    assert source.read_bytes() == original


@pytest.mark.native_media
@pytest.mark.parametrize("container", ["mkv", "mp4", "webm", "avi", "mov"])
async def test_real_video_containers(*, tmp_path: Path, container: str) -> None:
    """Supported suffixes produce streams that the real ffprobe can read."""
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
            "-f",
            "lavfi",
            "-i",
            "sine=sample_rate=48000",
            "-t",
            "1",
            "-c:v",
            "libx264",
            "-c:a",
            "aac",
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
            "stream=width,height,sample_rate",
            "-of",
            "csv=p=0",
            str(output),
        ]
    )
    assert b"64,48" in result
    assert b"48000" in result

    if container == "mov":
        compatible = await encode_delivery_candidate(output, 100_000)
        assert compatible.suffix == ".mp4"
        codecs = await run_media_command(
            [
                "ffprobe",
                "-v",
                "error",
                "-show_entries",
                "stream=codec_name",
                "-of",
                "csv=p=0",
                str(compatible),
            ]
        )
        assert set(codecs.splitlines()) == {b"h264", b"aac"}


@pytest.mark.native_media
async def test_parallel_x265_handles_rotation_and_odd_geometry(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rotated anamorphic input stays upright with isolated x265 pass statistics."""
    monkeypatch.chdir(tmp_path)
    source = Path("odd source.mp4")
    _ = await run_media_command(
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc=size=161x91:rate=24",
            "-vf",
            "setsar=4/3",
            "-t",
            "1",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv444p",
            str(source),
        ],
        30,
    )
    rotated = Path("rotated source.mp4")
    _ = await run_media_command(rotation_command(source, rotated), 30)
    encoding = VideoEncoding(video_codec="hevc")
    outputs = await asyncio.gather(
        compress_video(rotated, 50_000, encoding=encoding),
        compress_video(rotated, 50_000, encoding=encoding),
    )
    assert outputs[0] != outputs[1]
    entries = await asyncio.to_thread(lambda: set(tmp_path.iterdir()))
    assert entries == {tmp_path / path for path in [source, rotated, *outputs]}
    for output in outputs:
        result = await run_media_command(
            [
                "ffprobe",
                "-v",
                "error",
                "-show_entries",
                "stream=codec_name,width,height,display_aspect_ratio,pix_fmt",
                "-of",
                "default=nw=1",
                str(output),
            ],
            30,
        )
        assert b"codec_name=hevc" in result
        fields = dict(row.split(b"=", 1) for row in result.splitlines())
        frame_width, frame_height = int(fields[b"width"]), int(fields[b"height"])
        assert 0 < frame_width < frame_height <= 161
        assert frame_width % 2 == frame_height % 2 == 0
        ratio = next(
            row.partition(b"=")[2]
            for row in result.splitlines()
            if row.startswith(b"display_aspect_ratio=")
        )
        width, height = ratio.split(b":")
        assert int(width) / int(height) == pytest.approx(273 / 644, rel=0.004)
        assert b"pix_fmt=yuv420p" in result
        assert b"moov" in output.read_bytes()[:8192]


@pytest.mark.native_media
async def test_video_chooses_motion_and_default_audio(
    *,
    tmp_path: Path,
) -> None:
    """Cover art and a non-default audio track cannot displace the intended streams."""
    source = tmp_path / "multitrack.mp4"
    cover = tmp_path / "cover.jpg"
    with Image.new("RGB", (16, 16), "white") as image:
        image.save(cover)
    _ = await run_media_command(
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=80x60:rate=20",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=44100",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=880:sample_rate=48000",
            "-i",
            str(cover),
            "-map",
            "0:v",
            "-map",
            "1:a",
            "-map",
            "2:a",
            "-map",
            "3:v",
            "-c:v:0",
            "libx264",
            "-c:v:1",
            "copy",
            "-disposition:v:1",
            "attached_pic",
            "-c:a",
            "aac",
            "-disposition:a:0",
            "0",
            "-disposition:a:1",
            "default",
            "-t",
            "1",
            str(source),
        ],
        30,
    )
    output = await compress_video(source, 50_000)
    assert output.stat().st_size <= 50_000
    video = await run_media_command(
        [
            "ffprobe",
            "-v",
            "error",
            "-show_entries",
            "stream=width,height,sample_rate",
            "-of",
            "csv=p=0",
            str(output),
        ],
        30,
    )
    assert video.splitlines() == [b"80,60", b"48000"]


@pytest.mark.native_media
async def test_video_does_not_duplicate_variable_rate_frames(*, tmp_path: Path) -> None:
    """Variable gaps in an MP4 survive without being filled by duplicate frames."""
    source = tmp_path / "variable.mp4"
    _ = await run_media_command(
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=96x64:rate=30",
            "-vf",
            "select='not(mod(n,3))+not(mod(n,7))'",
            "-fps_mode",
            "vfr",
            "-t",
            "2",
            "-c:v",
            "libx264",
            str(source),
        ],
        30,
    )
    output = await compress_video(source, 100_000)
    args = [
        "ffprobe",
        "-v",
        "error",
        "-count_frames",
        "-show_entries",
        "stream=nb_read_frames,r_frame_rate,avg_frame_rate",
        "-of",
        "default=nw=1",
    ]
    before = await run_media_command([*args, str(source)], 30)
    after = await run_media_command([*args, str(output)], 30)
    assert next(row for row in before.splitlines() if b"nb_read_frames" in row) in after
    data = dict(row.split(b"=", 1) for row in after.splitlines())
    assert data[b"r_frame_rate"] != data[b"avg_frame_rate"]


@pytest.mark.native_media
async def test_real_gif_preserves_loop_animation_and_transparency(
    *, tmp_path: Path
) -> None:
    """Gifsicle lossless and reduced profiles preserve the displayed animation."""
    source = tmp_path / "animated.gif"
    frames = [Image.new("RGBA", (96, 64)) for _ in range(3)]
    try:
        for index, frame in enumerate(frames):
            ImageDraw.Draw(frame).rectangle(
                (10 + 8 * index, 10, 44 + 8 * index, 48), fill="red"
            )
        frames[0].save(
            source,
            save_all=True,
            append_images=frames[1:],
            duration=[60, 120, 90],
            loop=3,
            disposal=2,
            optimize=False,
        )
    finally:
        for frame in frames:
            frame.close()

    for target in (100_000, 1):
        output = await compress_image(source, target)
        with Image.open(source) as before, Image.open(output) as after:
            assert isinstance(before, GifImagePlugin.GifImageFile)
            assert isinstance(after, GifImagePlugin.GifImageFile)
            assert after.info.get("loop") == before.info.get("loop") == 3
            assert after.n_frames == before.n_frames == 3
            for index in range(3):
                before.seek(index)
                after.seek(index)
                assert after.info.get("duration") == before.info.get("duration")
                with (
                    before.convert("RGBA") as reference,
                    after.convert("RGBA") as frame,
                ):
                    assert frame.getpixel((0, 0)) == (0, 0, 0, 0)
                    if target > 1:
                        assert frame.tobytes() == reference.tobytes()
                    else:
                        assert frame.getpixel(
                            (frame.width // 3, frame.height // 3)
                        ) == (255, 0, 0, 255)


@pytest.mark.parametrize("mode", ["RGBA", "LA", "P", "RGB", "L", "1", "I;16"])
async def test_png_lossless_preserves_samples(*, tmp_path: Path, mode: str) -> None:
    """Preserve both pixel precision and tRNS/palette semantics when lossless fits."""
    source = tmp_path / "source.png"
    with Image.new(mode, (16, 16)) as image:
        if mode == "P":
            image.putpalette([255, 0, 0, 0, 255, 0, 0, 0, 255])
            image.putpixel((1, 1), 1)
            image.save(source, transparency=b"\x00\x80\xff")
        else:
            if mode == "I;16":
                image.putpixel((1, 1), 52_945)
            image.save(source)
    output = await compress_image(source, 10_000)
    with Image.open(source) as before, Image.open(output) as after:
        assert after.mode == before.mode
        assert after.tobytes() == before.tobytes()
        assert after.info.get("transparency") == before.info.get("transparency")


async def test_png_keeps_multichannel_16_bit_input_if_it_fits(
    *, tmp_path: Path
) -> None:
    """Writing an 8-bit Pillow decode would silently discard real sample precision."""
    source = tmp_path / "rgb48.png"
    header = struct.pack(">IIBBBBB", 2, 1, 16, 2, 0, 0, 0)
    samples = struct.pack(">6H", 255, 14_212, 65_535, 65_534, 19_977, 0)
    chunks = [
        (b"IHDR", header),
        (b"IDAT", zlib.compress(b"\0" + samples)),
        (b"IEND", b""),
    ]
    contents = b"\x89PNG\r\n\x1a\n" + b"".join(
        struct.pack(">I", len(data))
        + tag
        + data
        + struct.pack(">I", zlib.crc32(tag + data))
        for tag, data in chunks
    )
    _ = source.write_bytes(contents)
    output = await compress_image(source, len(contents))
    assert output.read_bytes() == contents


@pytest.mark.parametrize("mode", ["RGBA", "LA", "P", "CMYK"])
async def test_unexpected_jpeg_modes(*, tmp_path: Path, mode: str) -> None:
    """Decode mislabelled alpha media with a white matte, or normalize CMYK."""
    source = tmp_path / "source.jpg"
    with Image.new(mode, (64, 64)) as image:
        if mode == "P":
            image.putpalette([0, 0, 0])
            image.save(source, "PNG", transparency=0)
        else:
            image.save(source, "JPEG" if mode == "CMYK" else "PNG")
    output = await compress_image(source, 5000)
    with Image.open(output) as image:
        assert image.info.get("progressive")
        with image.convert("RGB") as rgb:
            assert rgb.getpixel((32, 32)) == (255, 255, 255)


async def test_jpeg_preserves_icc_profile(*, tmp_path: Path) -> None:
    """Stripping orientation metadata must not discard the matching color profile."""
    source = tmp_path / "profile.jpg"
    # createProfile omits the return annotation for Pillow's native CMS profile.
    native = ImageCms.createProfile("sRGB")  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    profile = ImageCms.ImageCmsProfile(native).tobytes()  # pyright: ignore[reportUnknownArgumentType]
    with Image.new("RGB", (16, 16), "blue") as image:
        image.save(source, icc_profile=profile)
    output = await compress_image(source, 5000)
    with Image.open(output) as image:
        assert image.info.get("icc_profile") == profile


async def test_jpeg_search_fits_quality_between_old_steps(*, tmp_path: Path) -> None:
    """Use available bytes for image detail at the original resolution."""
    source = tmp_path / "detail.jpg"
    size = (192, 128)
    texture = Random(7).randbytes(size[0] * size[1])  # noqa: S311 -- deterministic test pixels
    with Image.frombytes("L", size, texture) as image:
        image.save(source, quality=98)
    with Image.open(source) as original, BytesIO() as budget, BytesIO() as old:
        original.save(budget, "JPEG", quality=88, optimize=True, progressive=True)
        original.save(old, "JPEG", quality=75, optimize=True)
        target = budget.tell()
        minimum = old.tell()
    output = await compress_image(source, target)
    assert minimum < output.stat().st_size <= target
    with Image.open(output) as image:
        assert image.size == size
        assert image.info.get("progressive")


async def test_jpeg_compares_full_size_at_a_tight_budget(*, tmp_path: Path) -> None:
    """Preserve full-size detail when downscaling yields similar luma error."""
    source = tmp_path / "texture.jpg"
    with textured_picture() as image:
        size = image.size
        image.save(source, quality=98)
    target = int(source.stat().st_size * 0.04)
    output = await compress_image(source, target)
    assert output.stat().st_size <= target
    with Image.open(output) as image:
        assert image.size == size


async def test_png_tight_budget_preserves_meaningful_alpha(*, tmp_path: Path) -> None:
    """A lossy PNG must retain transparent, opaque and semi-transparent regions."""
    source = tmp_path / "alpha.png"
    size = (320, 240)
    texture = Random(9).randbytes(size[0] * size[1] * 3)  # noqa: S311 -- deterministic test pixels
    with Image.frombytes("RGB", size, texture) as image, Image.new("L", size) as alpha:
        alpha.paste(127, (80, 0, 240, 240))
        alpha.paste(255, (240, 0, 320, 240))
        image.putalpha(alpha)
        metadata = PngImagePlugin.PngInfo()
        metadata.add(b"gAMA", (45_455).to_bytes(4, "big"))
        metadata.add(b"sRGB", bytes([0]))
        image.save(source, pnginfo=metadata)
    output = await compress_image(source, 45_000)
    assert output.stat().st_size <= 45_000
    with Image.open(output) as encoded, encoded.convert("RGBA") as image:
        assert encoded.info.get("gamma") == pytest.approx(0.45455)
        assert encoded.info.get("srgb") == 0
        with image.getchannel("A") as alpha:
            assert alpha.getpixel((image.width // 8, image.height // 2)) == 0
            assert alpha.getpixel(
                (image.width // 2, image.height // 2)
            ) == pytest.approx(127, abs=15)
            assert alpha.getpixel(
                (image.width * 7 // 8, image.height // 2)
            ) == pytest.approx(255, abs=15)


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
    third_entered = asyncio.Event()
    release = asyncio.Event()

    async def reserve_output(
        source: Path, _suffix: str, output_dir: Path | None = None
    ) -> Path:
        assert output_dir is None
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        if source.name == "c.jpg":
            third_entered.set()
        elif active == 2:
            entered.set()
        try:
            _ = await release.wait()
            raise PreparationError(PreparationFailure.ENCODER_UNAVAILABLE)
        finally:
            active -= 1

    async def encode(source: Path) -> None:
        with pytest.raises(PreparationError, match="encoder_unavailable"):
            _ = await compress_image(source, 1)

    monkeypatch.setattr(image_encoding, "reserve_output_async", reserve_output)
    monkeypatch.setattr(gif, "reserve_output_async", reserve_output)
    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        first = tasks.create_task(encode(Path("a.jpg")))
        _ = tasks.create_task(encode(Path("b.gif")))
        _ = await entered.wait()
        _ = tasks.create_task(encode(Path("c.jpg")))
        _ = first.cancel()
        _ = await third_entered.wait()
        release.set()
    assert first.cancelled()
    assert peak == 2
    assert active == 0


def test_encoder_capacity_does_not_retain_closed_loop() -> None:
    """A queued encoder leaves no cached semaphore holding a closed event loop."""

    async def use_encoder_slots() -> weakref.ReferenceType[asyncio.AbstractEventLoop]:
        loop = asyncio.get_running_loop()
        release = asyncio.Event()

        async def occupy_slot() -> None:
            async with media_limits.media_work_slot():
                _ = await release.wait()

        async with asyncio.TaskGroup() as tasks:
            for _index in range(media_limits.ENCODER_CONCURRENCY + 1):
                _ = tasks.create_task(occupy_slot())
            _ = loop.call_soon(release.set)
        return weakref.ref(loop)

    closed_loop = asyncio.run(use_encoder_slots())
    _ = gc.collect()
    assert closed_loop() is None


@pytest.mark.parametrize("suffix", [".gif", ".mp4"])
async def test_total_budget_cleans_output(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    suffix: str,
) -> None:
    """The shared deadline covers GIF attempts and the initial video probe."""
    source = tmp_path / f"source{suffix}"
    _ = source.write_bytes(b"original")
    cancelled = asyncio.Event()

    async def blocked_command(_command: list[str]) -> bytes:
        try:
            await asyncio.Future[None]()
        finally:
            cancelled.set()
        return b""

    monkeypatch.setattr(media_limits, "ENCODING_DEADLINE", 0.1)
    monkeypatch.setattr(
        gif if suffix == ".gif" else probe, "run_media_command", blocked_command
    )
    conversion = (
        compress_image(source, 1) if suffix == ".gif" else compress_video(source, 1)
    )
    with pytest.raises(TimeoutError):
        _ = await conversion
    assert cancelled.is_set()
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [source]


async def test_image_pixel_limit(
    *, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pixel ceiling rejects decoding without leaving a reserved output."""
    source = tmp_path / "large.png"
    with Image.new("RGB", (16, 16)) as image:
        image.save(source)
    monkeypatch.setattr(image_encoding, "MAX_IMAGE_PIXELS", 100)
    with pytest.raises(ValueError, match="pixel count"):
        _ = await compress_image(source, 1000)
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [source]
