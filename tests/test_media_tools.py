"""Media conversion contracts with real images and controlled subprocess I/O."""

import asyncio
import json
import os
import sys
import threading
from pathlib import Path

import pytest
from PIL import Image

from utils import media
from utils.async_file_utils import (
    file_exists,
    get_count_of_files,
    get_file_size,
    get_files,
    remove_file,
    touch_file_exclusive,
    write_to_file,
    write_to_file_exclusive,
)
from utils.media import files, gif, process
from utils.media import limits as media_limits
from utils.media import probe as probe_tools
from utils.media import video as video_encoding
from utils.media.errors import PreparationError
from utils.media.probe import parse_video_source
from utils.media.video import allocate_bitrates

_PROBE_DURATION = b'{"format":{"duration":"10"}}'


def video_probe(*, audio: bool = False) -> bytes:
    """Return representative ffprobe JSON with optionally selected audio."""
    streams: list[dict[str, object]] = [
        {
            "index": 0,
            "codec_type": "video",
            "width": 1919,
            "height": 1080,
            "avg_frame_rate": "60/1",
        },
    ]
    if audio:
        streams.extend(
            [
                {"index": 1, "codec_type": "audio", "bit_rate": "128000"},
                {
                    "index": 2,
                    "codec_type": "audio",
                    "bit_rate": "16000",
                    "disposition": {"default": 1},
                },
            ]
        )
    return json.dumps({"format": {"duration": "10"}, "streams": streams}).encode()


@pytest.mark.parametrize("suffix", [".png", ".jpg", ".jpeg"])
@pytest.mark.parametrize("target", [1, 100_000])
async def test_real_static_image_conversion(
    *, tmp_path: Path, suffix: str, target: int
) -> None:
    """Outputs are readable, originals survive, and concurrent names do not collide."""
    source = tmp_path / f"image{suffix}"
    with Image.new("RGB", (16, 16), "red") as image:
        image.save(source)
    original = await asyncio.to_thread(source.read_bytes)
    first, second = await asyncio.gather(
        media.compress_image(source, target), media.compress_image(source, target)
    )
    assert first != second
    assert await asyncio.to_thread(source.read_bytes) == original
    for output in (first, second):
        with Image.open(output) as image:
            _ = image.load()
            if target > 1:
                assert image.size == (16, 16)
                assert output.stat().st_size <= target
            else:
                assert image.width <= 16
                assert image.height == image.width


@pytest.mark.parametrize("suffix", [".png", ".jpg"])
async def test_corrupt_image_does_not_leave_output(
    *, tmp_path: Path, suffix: str
) -> None:
    """Failed decodes leave only the original, corrupt source for diagnosis."""
    source = tmp_path / f"bad{suffix}"
    _ = source.write_bytes(b"corrupt")
    with pytest.raises(PreparationError, match="invalid_media"):
        _ = await media.compress_image(source, 10)
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [source]


@pytest.mark.parametrize("duration", ["nan", "inf", "0", "-1", "invalid", True])
async def test_invalid_video_duration(
    *, duration: str | bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Invalid probe output cannot be used for bitrate division."""

    async def run(_command: list[str]) -> bytes:
        probe: dict[str, object] = {
            "streams": [{"index": 0, "codec_type": "video", "width": 1, "height": 1}],
            "format": {"duration": duration},
        }
        return json.dumps(probe).encode()

    monkeypatch.setattr(probe_tools, "run_media_command", run)
    monkeypatch.setattr(video_encoding, "run_media_command", run)
    with pytest.raises(ValueError, match="duration"):
        _ = await media.compress_video(Path("source.mp4"), 100)


@pytest.mark.parametrize("raw", [b"[1]", b"invalid", _PROBE_DURATION])
def test_probe_rejects_unusable_video(*, raw: bytes) -> None:
    """Unusable or malformed probe results fail before starting an encoder."""
    with pytest.raises(ValueError, match=r"video stream|Expecting value"):
        _ = parse_video_source(raw)


@pytest.mark.parametrize(
    "encoding",
    [
        (None, None, None, "libx264", "aac"),
        ("webm", None, None, "libvpx-vp9", "libopus"),
        (None, "vp9", "opus", "libvpx-vp9", "libopus"),
        ("webm", "vp8", "vorbis", "libvpx", "libvorbis"),
        ("mp4", "unsupported", "unsupported", "libx264", "aac"),
        ("mp4", "av1", "libopus", "libaom-av1", "libopus"),
        ("mp4", "h264", "mp3", "libx264", "libmp3lame"),
        ("mp4", "h264", "vorbis", "libx264", "aac"),
        ("mov", "vp9", "opus", "libx264", "aac"),
    ],
)
async def test_video_passes_and_codec_compatibility(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    encoding: tuple[str | None, str | None, str | None, str, str],
) -> None:
    """Both passes share video settings; the second pass owns the final output."""
    container, video, audio, expected_video, expected_audio = encoding
    calls: list[list[str]] = []

    async def run(command: list[str], *, cwd: Path | None = None) -> bytes:
        if command[0] == "ffprobe":
            return video_probe(audio=True)
        assert cwd is not None
        assert cwd.parent == tmp_path
        assert Path(command[command.index("-i") + 1]).is_absolute()
        calls.append(command)
        if command[command.index("-pass") + 1] == "2":
            _ = await asyncio.to_thread(Path(command[-1]).write_bytes, b"encoded")
        return b""

    monkeypatch.setattr(probe_tools, "run_media_command", run)
    monkeypatch.setattr(video_encoding, "run_media_command", run)
    output = await media.compress_video(
        tmp_path / "video.mp4",
        100_000,
        encoding=media.VideoEncoding(container, video, audio),
    )
    assert output.read_bytes() == b"encoded"
    assert len(calls) == 2
    assert all(
        command[command.index("-c:v") + 1] == expected_video for command in calls
    )
    assert calls[1][calls[1].index("-c:a") + 1] == expected_audio
    assert calls[0][calls[0].index("-map") + 1] == "0:0"
    assert calls[1][calls[1].index("-c:a") - 1] == "0:2"
    assert calls[1][calls[1].index("-b:a") + 1] == "16000"
    assert ("+faststart" in calls[1]) == (output.suffix in {".mp4", ".mov"})
    if expected_video == "libvpx-vp9":
        assert all("-row-mt" in command for command in calls)
        assert [c[c.index("-cpu-used") + 1] for c in calls] == ["4", "2"]


async def test_video_failure_cleans_output(
    *, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed encoder must not leave a successful-looking file behind."""

    async def run(command: list[str], *, cwd: Path | None = None) -> bytes:
        if command[0] == "ffprobe":
            return video_probe()
        assert cwd is not None
        msg = "encoder failed"
        raise RuntimeError(msg)

    monkeypatch.setattr(probe_tools, "run_media_command", run)
    monkeypatch.setattr(video_encoding, "run_media_command", run)
    with pytest.raises(RuntimeError, match="encoder failed"):
        _ = await media.compress_video(tmp_path / "video.mp4", 100_000)
    assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))


@pytest.mark.parametrize("retry_size", [5000, 11_000, 14_000, 0])
async def test_video_retry_keeps_best_valid_output(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    retry_size: int,
) -> None:
    """Reallocate once after overshoot and never discard a smaller valid encode."""
    rates: list[int] = []

    async def run(command: list[str], *, cwd: Path | None = None) -> bytes:
        if command[0] == "ffprobe":
            return video_probe()
        assert cwd is not None
        assert "-an" in command
        if command[command.index("-pass") + 1] == "2":
            size = retry_size if rates else 13_000
            rates.append(int(command[command.index("-b:v") + 1]))
            _ = await asyncio.to_thread(Path(command[-1]).write_bytes, b"0" * size)
        return b""

    monkeypatch.setattr(probe_tools, "run_media_command", run)
    monkeypatch.setattr(video_encoding, "run_media_command", run)
    output = await media.compress_video(tmp_path / "source.mp4", 10_000)
    assert output.stat().st_size == min(13_000, retry_size or 13_000)
    assert len(rates) == 2
    assert 0 < rates[1] < rates[0] <= 8000
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [output]


@pytest.mark.parametrize("stop", ["deadline", "cancel"])
async def test_video_retry_interruption_owns_first_result(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stop: str,
) -> None:
    """An expired budget keeps the first result; external cancellation cleans it."""
    retry_started = asyncio.Event()

    async def run(command: list[str], *, cwd: Path | None = None) -> bytes:
        if command[0] == "ffprobe":
            return video_probe()
        assert cwd is not None
        output = Path(command[-1])
        if output.name == "first":
            _ = await asyncio.to_thread(output.write_bytes, b"v" * 13_000)
        elif output.name == "second":
            retry_started.set()
            await asyncio.Future[None]()
        return b""

    monkeypatch.setattr(probe_tools, "run_media_command", run)
    monkeypatch.setattr(video_encoding, "run_media_command", run)
    if stop == "deadline":
        monkeypatch.setattr(media_limits, "ENCODING_DEADLINE", 0.7)
    task = asyncio.create_task(media.compress_video(tmp_path / "source.mp4", 10_000))
    try:
        _ = await asyncio.wait_for(retry_started.wait(), 4)
        if stop == "cancel":
            _ = task.cancel()
            with pytest.raises(asyncio.CancelledError):
                _ = await task
            assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))
        else:
            output = await task
            assert output.stat().st_size == 13_000
            assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [output]
    finally:
        if not task.done():
            _ = task.cancel()
            _ = await asyncio.gather(task, return_exceptions=True)


async def test_direct_gif_has_budget_and_keeps_valid_profile(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed profile does not mask a valid GIF produced earlier."""
    inputs = [b"original size", b"best", b""]
    sizes = iter(inputs)

    async def run(command: list[str]) -> bytes:
        content = next(sizes, b"")
        if not content:
            msg = "bad optional profile"
            raise RuntimeError(msg)
        _ = await asyncio.to_thread(Path(command[-1]).write_bytes, content)
        return b""

    monkeypatch.setattr(gif, "run_media_command", run)
    result = await gif.compress_gif(tmp_path / "source.gif", 1)
    assert result.read_bytes() == b"best"
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [result]


async def test_direct_gif_timeout_clears_reservation(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Direct callers get the same total budget and cleanup as format dispatch."""

    async def run(_command: list[str]) -> bytes:
        await asyncio.Future[None]()
        return b""

    monkeypatch.setattr(media_limits, "ENCODING_DEADLINE", 0.1)
    monkeypatch.setattr(gif, "run_media_command", run)
    with pytest.raises(TimeoutError):
        _ = await gif.compress_gif(tmp_path / "source.gif", 100)
    assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))


async def test_gif_profile_timeout_can_fall_back_to_a_fitting_encode(
    *, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A per-profile timeout leaves the remaining profiles available."""
    source = tmp_path / "source.gif"
    _ = source.write_bytes(b"original")

    async def run(command: list[str]) -> bytes:
        output = Path(command[-1])
        if output.name == "profile-0.gif":
            msg = "optional profile timed out"
            raise TimeoutError(msg)
        content = b"oversized" if output.name == "lossless.gif" else b"fits"
        _ = await asyncio.to_thread(output.write_bytes, content)
        return b""

    monkeypatch.setattr(gif, "run_media_command", run)
    result = await media.encode_delivery_candidate(source, 4)
    assert result.read_bytes() == b"fits"


@pytest.mark.parametrize("fits", [True, False])
async def test_gif_never_removes_unrelated_temp_file(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fits: bool,
) -> None:
    """GIF attempts use private scratch storage and preserve cwd/temp.gif."""
    monkeypatch.chdir(tmp_path)
    keep = tmp_path / "temp.gif"
    _ = keep.write_bytes(b"keep")

    async def run(command: list[str]) -> bytes:
        # Scratch and final files must share a filesystem for an atomic replace.
        assert Path(command[-1]).parent.parent == tmp_path
        _ = await asyncio.to_thread(
            Path(command[-1]).write_bytes, b"ok" if fits else b"oversize"
        )
        return b""

    monkeypatch.setattr(gif, "run_media_command", run)
    output = await media.compress_image(tmp_path / "source.gif", 2)
    assert output.read_bytes() == (b"ok" if fits else b"oversize")
    assert keep.read_bytes() == b"keep"


@pytest.mark.parametrize(("target", "expected_size"), [(75, 73), (1, 60)])
async def test_gif_profiles_are_bounded_without_assuming_monotonic_sizes(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    target: int,
    expected_size: int,
) -> None:
    """A larger later profile cannot mask an earlier valid or smaller encode."""
    sizes = iter([100, 91, 95, 73, 60, 79, 81])
    calls: list[list[str]] = []

    async def run(command: list[str]) -> bytes:
        calls.append(command)
        _ = await asyncio.to_thread(Path(command[-1]).write_bytes, b"x" * next(sizes))
        return b""

    monkeypatch.setattr(gif, "run_media_command", run)
    output = await media.compress_image(tmp_path / "source.gif", target)
    assert output.stat().st_size == expected_size
    assert 1 < len(calls) <= 7
    assert "--optimize=3" in calls[0]
    assert not any(option.startswith(("--colors=", "--lossy=")) for option in calls[0])
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [output]


async def test_cancelled_output_reservation_is_cleaned(
    *, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancellation cannot abandon a file created by an in-flight worker."""
    entered, release = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()

    def delayed_reservation(
        source: Path, suffix: str, output_dir: Path | None = None
    ) -> Path:
        assert output_dir is None
        output = source.with_name(f"{source.stem}_reserved{suffix}")
        with output.open("xb"):
            pass
        _ = loop.call_soon_threadsafe(entered.set)
        assert release.wait(3)
        return output

    monkeypatch.setattr(files, "_reserve_output", delayed_reservation)
    async with asyncio.timeout(3):
        task = asyncio.create_task(media.compress_image(tmp_path / "image.png", 100))
        try:
            _ = await entered.wait()
            _ = task.cancel()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            _ = await task
    assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))


async def test_media_command_success_and_failure() -> None:
    """Exercise actual subprocess execution without requiring FFmpeg."""
    assert (
        await process.run_media_command([sys.executable, "-c", "print('ok')"])
    ).strip() == b"ok"
    with pytest.raises(RuntimeError, match="failed"):
        _ = await process.run_media_command(
            [sys.executable, "-c", "raise SystemExit(1)"]
        )


async def test_media_command_timeout_reaps_child() -> None:
    """Timeout exercises process termination and pipe draining."""
    # The Windows venv launcher spawns a second process that inherits the pipes.
    executable = (
        str(Path(sys.base_prefix) / "python.exe") if os.name == "nt" else sys.executable
    )
    with pytest.raises(TimeoutError):
        _ = await process.run_media_command(
            [executable, "-c", "import time; time.sleep(10)"], 0.1
        )


@pytest.mark.parametrize(
    ("size", "duration"), [(1000000, 10.0), (25000, 10.0), (100, 10.0)]
)
def test_bitrates_preserve_budget(*, size: int, duration: float) -> None:
    """Allocated streams exactly consume the available bit budget."""
    video, audio = allocate_bitrates(size, duration)
    assert video > 0
    assert audio > 0
    assert video + audio == pytest.approx(size * 8 / duration)


def test_audio_budget_favors_video_and_honors_the_source_bitrate() -> None:
    """No bits are reserved for missing audio or added above its observed bitrate."""
    assert allocate_bitrates(25_000, 1, has_audio=False) == (200_000, 0)
    assert allocate_bitrates(25_000, 1, source_audio_bps=16_000) == (
        184_000,
        16_000,
    )
    assert allocate_bitrates(25_000, 1) == (170_000, 30_000)


async def test_async_file_operations(*, tmp_path: Path) -> None:
    """Creation, overwrite, exclusive ownership, enumeration and deletion agree."""
    folder = tmp_path / "nested"
    folder.mkdir()
    source = folder / "source"
    await write_to_file_exclusive(source, b"abc")
    with pytest.raises(FileExistsError):
        await write_to_file_exclusive(source, b"replace")
    assert await get_file_size(source) == 3
    await write_to_file(source, b"x")
    assert await get_file_size(source) == 1
    empty = tmp_path / "empty"
    await touch_file_exclusive(empty)
    with pytest.raises(FileExistsError):
        await touch_file_exclusive(empty)
    assert {path async for path in get_files(tmp_path)} == {source, empty}
    assert await get_count_of_files(tmp_path) == 2
    await remove_file(source)
    assert not await file_exists(source)
    assert [path async for path in get_files(source)] == []
