"""Repeated cancellation retains ownership until native filesystem work finishes."""

import asyncio
import threading
from asyncio.subprocess import Process
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from core.models import FileRecord
from core.repositories import FileRepository
from core.services import file_manager as manager_module
from core.services.file_manager import FileManager
from tests.doubles import double
from utils import media
from utils.media import compression, files, gif, image, process


async def cancel_and_checkpoint[T](task: asyncio.Task[T]) -> None:
    """Deliver cancellation before returning control to the test."""
    checkpoint = asyncio.Event()
    _ = task.cancel()
    _ = asyncio.get_running_loop().call_soon(checkpoint.set)
    _ = await checkpoint.wait()


@pytest.mark.parametrize("stage", ["reservation", "encoding"])
async def test_repeated_cancellation_waits_for_image_worker(
    *, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    """A second cancellation cannot detach a writer or leave its late output."""
    source = tmp_path / "source.png"
    _ = source.write_bytes(b"original")
    entered, release, finished = asyncio.Event(), threading.Event(), threading.Event()
    loop = asyncio.get_running_loop()

    def write_after_release(output: Path) -> None:
        try:
            _ = loop.call_soon_threadsafe(entered.set)
            assert release.wait(5), "worker release timed out"
            _ = output.write_bytes(b"converted")
        finally:
            finished.set()

    def reserve(path: Path, suffix: str, output_dir: Path | None = None) -> Path:
        assert output_dir is None
        output = path.with_name(f"{path.stem}_compressed{suffix}")
        write_after_release(output)
        return output

    def encode(_path: Path, output: Path, _target: int) -> None:
        write_after_release(output)

    monkeypatch.setattr(
        files if stage == "reservation" else image,
        "_reserve_output" if stage == "reservation" else "_compress_pillow",
        reserve if stage == "reservation" else encode,
    )
    task = asyncio.create_task(media.compress_image(source, 100))
    try:
        async with asyncio.timeout(5):
            _ = await entered.wait()
            await cancel_and_checkpoint(task)
            await cancel_and_checkpoint(task)
            assert not task.done(), "resource owner detached from its active worker"
            release.set()
            (result,) = await asyncio.gather(task, return_exceptions=True)
            assert isinstance(result, asyncio.CancelledError)
    finally:
        release.set()
        assert await asyncio.to_thread(finished.wait, 5)
        _ = await asyncio.gather(task, return_exceptions=True)
    assert source.read_bytes() == b"original"
    entries = await asyncio.to_thread(lambda: list(tmp_path.iterdir()))
    assert entries == [source]


async def test_repeated_cancellation_waits_for_conversion_move(
    *,
    tmp_path: Path,
    database: FileRepository,
    monkeypatch: pytest.MonkeyPatch,
    sample_file_record: FileRecord,
) -> None:
    """Finalization cannot publish an orphan after its owner has cancelled."""
    source, intermediate = tmp_path / "source.png", tmp_path / "intermediate.png"
    _ = source.write_bytes(b"original")
    _ = intermediate.write_bytes(b"converted")
    sample_file_record.file_path = source
    sample_file_record.file_size = 8
    entered, release, finished = asyncio.Event(), threading.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    replace = Path.replace

    def blocked_move(path: Path, destination: Path) -> Path:
        try:
            _ = loop.call_soon_threadsafe(entered.set)
            assert release.wait(5), "worker release timed out"
            return replace(path, destination)
        finally:
            finished.set()

    monkeypatch.setattr(Path, "replace", blocked_move)
    monkeypatch.setattr(manager_module, "CONVERTED_DIR", tmp_path / "converted")
    monkeypatch.setattr(
        compression, "compress_image", AsyncMock(return_value=intermediate)
    )
    task = asyncio.create_task(FileManager(database).compress_file(sample_file_record))
    try:
        async with asyncio.timeout(5):
            _ = await entered.wait()
            await cancel_and_checkpoint(task)
            await cancel_and_checkpoint(task)
            assert not task.done(), "finalization detached from its filesystem worker"
            release.set()
            (result,) = await asyncio.gather(task, return_exceptions=True)
            assert isinstance(result, asyncio.CancelledError)
    finally:
        release.set()
        assert await asyncio.to_thread(finished.wait, 5)
        _ = await asyncio.gather(task, return_exceptions=True)
    assert source.read_bytes() == b"original"
    assert not intermediate.exists()
    assert not list((tmp_path / "converted").rglob("*.png"))


async def test_repeated_cancellation_waits_for_process_reaping(
    *, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The process owner waits for killed-child pipe draining after repeated cancel."""
    entered, killed, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def communicate() -> tuple[bytes, bytes]:
        entered.set()
        _ = await release.wait()
        return b"", b""

    child = double(
        Process,
        returncode=None,
        communicate=communicate,
        kill=MagicMock(side_effect=killed.set),
    )
    monkeypatch.setattr(
        asyncio, "create_subprocess_exec", AsyncMock(return_value=child)
    )
    task = asyncio.create_task(process.run_media_command(["encoder"]))
    try:
        async with asyncio.timeout(5):
            _ = await entered.wait()
            await cancel_and_checkpoint(task)
            _ = await killed.wait()
            await cancel_and_checkpoint(task)
            assert not task.done(), "child pipe draining was abandoned"
            release.set()
            (result,) = await asyncio.gather(task, return_exceptions=True)
            assert isinstance(result, asyncio.CancelledError)
    finally:
        release.set()
        _ = await asyncio.gather(task, return_exceptions=True)


async def test_cancel_during_native_process_startup(
    *,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A child created after cancellation is still killed and reaped."""
    starting, release, reaped = asyncio.Event(), asyncio.Event(), asyncio.Event()
    kill = MagicMock()

    async def communicate() -> tuple[bytes, bytes]:
        reaped.set()
        return b"", b""

    async def start(*_args: str, **_options: object) -> Process:
        starting.set()
        _ = await release.wait()
        return double(Process, returncode=None, communicate=communicate, kill=kill)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", start)
    task = asyncio.create_task(process.run_media_command(["encoder"]))
    try:
        async with asyncio.timeout(5):
            _ = await starting.wait()
            await cancel_and_checkpoint(task)
            await cancel_and_checkpoint(task)
            assert not task.done()
            kill.assert_not_called()
            release.set()
            result = await asyncio.gather(task, return_exceptions=True)
            assert isinstance(result[0], asyncio.CancelledError)
    finally:
        release.set()
        _ = await asyncio.gather(task, return_exceptions=True)
    kill.assert_called_once()
    assert reaped.is_set()


@pytest.mark.parametrize("stage", ["publish", "cleanup"])
async def test_cancel_gif_publication_or_cleanup(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
) -> None:
    """Repeated cancellation cannot release a GIF path before its writer settles."""
    source = tmp_path / "source.gif"
    _ = source.write_bytes(b"original")
    entered = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()
    replace, unlink = Path.replace, Path.unlink

    def block() -> None:
        _ = loop.call_soon_threadsafe(entered.set)
        assert release.wait(5)

    def replace_candidate(path: Path, destination: Path) -> Path:
        block()
        return replace(path, destination)

    def unlink_output(path: Path, *, missing_ok: bool = False) -> None:
        if path.name == "source_compressed.gif":
            block()
        unlink(path, missing_ok=missing_ok)

    async def command(args: list[str]) -> bytes:
        if stage == "cleanup":
            msg = "encoder failed"
            raise RuntimeError(msg)
        _ = await asyncio.to_thread(Path(args[-1]).write_bytes, b"valid")
        return b""

    monkeypatch.setattr(gif, "run_media_command", command)
    if stage == "publish":
        monkeypatch.setattr(Path, "replace", replace_candidate)
    else:
        monkeypatch.setattr(Path, "unlink", unlink_output)
    task = asyncio.create_task(media.compress_image(source, 128))
    try:
        async with asyncio.timeout(5):
            _ = await entered.wait()
            await cancel_and_checkpoint(task)
            await cancel_and_checkpoint(task)
            assert not task.done()
            release.set()
            _ = await asyncio.gather(task, return_exceptions=True)
            assert task.cancelled()
    finally:
        release.set()
        _ = await asyncio.gather(task, return_exceptions=True)
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [source]
    assert source.read_bytes() == b"original"
