"""Media conversion contracts with real images and controlled subprocess I/O."""

import asyncio
import os
import sys
import threading
from pathlib import Path

import pytest
from PIL import Image

from utils import compress_utils as media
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
            assert image.size == (16, 16)


@pytest.mark.parametrize("suffix", [".png", ".jpg"])
async def test_corrupt_image_does_not_leave_output(
    *, tmp_path: Path, suffix: str
) -> None:
    """Failed decodes leave only the original, corrupt source for diagnosis."""
    source = tmp_path / f"bad{suffix}"
    _ = source.write_bytes(b"corrupt")
    with pytest.raises(OSError, match="cannot identify image"):
        _ = await media.compress_image(source, 10)
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [source]


@pytest.mark.parametrize("raw", [b"nan", b"inf", b"0", b"-1", b"invalid"])
async def test_invalid_video_duration(
    *, raw: bytes, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Invalid probe output cannot be used for bitrate division."""

    async def run(_command: list[str]) -> bytes:
        return raw

    monkeypatch.setattr(media, "run_media_command", run)
    assert await media.get_video_duration(Path("source.mp4")) is None
    with pytest.raises(ValueError, match="duration"):
        _ = await media.compress_video(Path("source.mp4"), 100)


@pytest.mark.parametrize(
    "encoding",
    [
        (None, None, None, "libx264", "aac"),
        ("webm", None, None, "libvpx-vp9", "libopus"),
        (None, "libvpx-vp9", "opus", "libvpx-vp9", "opus"),
        ("mp4", "unsupported", "unsupported", "libx264", "aac"),
        ("mp4", "av1", "libopus", "av1", "libopus"),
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

    async def run(command: list[str]) -> bytes:
        if command[0] == "ffprobe":
            return b"10.0"
        calls.append(command)
        if command[command.index("-pass") + 1] == "2":
            _ = await asyncio.to_thread(Path(command[-1]).write_bytes, b"encoded")
        return b""

    monkeypatch.setattr(media, "run_media_command", run)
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


async def test_video_failure_cleans_output(
    *, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed encoder must not leave a successful-looking file behind."""

    async def run(command: list[str]) -> bytes:
        if command[0] == "ffprobe":
            return b"10"
        msg = "encoder failed"
        raise RuntimeError(msg)

    monkeypatch.setattr(media, "run_media_command", run)
    with pytest.raises(RuntimeError, match="encoder failed"):
        _ = await media.compress_video(tmp_path / "video.mp4", 100_000)
    assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))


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

    monkeypatch.setattr(media, "run_media_command", run)
    output = await media.compress_image(tmp_path / "source.gif", 2)
    assert output.read_bytes() == (b"ok" if fits else b"oversize")
    assert keep.read_bytes() == b"keep"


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

    monkeypatch.setattr(media, "_reserve_output", delayed_reservation)
    async with asyncio.timeout(3):
        task = asyncio.create_task(media.compress_png(tmp_path / "image.png", 100))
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
        await media.run_media_command([sys.executable, "-c", "print('ok')"])
    ).strip() == b"ok"
    with pytest.raises(RuntimeError, match="failed"):
        _ = await media.run_media_command([sys.executable, "-c", "raise SystemExit(1)"])


async def test_media_command_timeout_reaps_child() -> None:
    """Timeout exercises process termination and pipe draining."""
    # The Windows venv launcher spawns a second process that inherits the pipes.
    executable = (
        str(Path(sys.base_prefix) / "python.exe") if os.name == "nt" else sys.executable
    )
    with pytest.raises(TimeoutError):
        _ = await media.run_media_command(
            [executable, "-c", "import time; time.sleep(10)"], 0.1
        )


@pytest.mark.parametrize(
    ("size", "duration"), [(1000000, 10.0), (25000, 10.0), (100, 10.0)]
)
def test_bitrates_preserve_budget(*, size: int, duration: float) -> None:
    """Allocated streams exactly consume the available bit budget."""
    video, audio = media.allocate_bitrates(size, duration)
    assert video > 0
    assert audio > 0
    assert video + audio == pytest.approx(size * 8 / duration)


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
