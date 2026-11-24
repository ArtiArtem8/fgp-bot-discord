"""Audit regressions using real temporary files and transactional SQLite."""

import asyncio
import hashlib
import threading
from pathlib import Path
from unittest.mock import AsyncMock

import aiosqlite
import discord
import pytest

from config import MAX_FILE_SIZE
from core.models import FileRecord
from core.repositories import FileRepository
from core.services import file_manager as manager_module
from core.services.file_manager import FileManager
from tests.doubles import double
from utils import async_file_utils
from utils.async_file_utils import write_to_file_exclusive
from utils.media import compression as media_encoder


@pytest.fixture(name="manager")
def manager_fixture(
    database: FileRepository,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> FileManager:
    """Keep all scanned and converted paths inside the test directory."""
    media = tmp_path / "media"
    media.mkdir()
    monkeypatch.setattr(manager_module, "CATEGORY_MAP", {media: "meme"})
    monkeypatch.setattr(manager_module, "CONVERTED_DIR", tmp_path / "converted")
    return FileManager(database)


@pytest.mark.parametrize("confirm", [False, True])
async def test_pending_upload_is_invisible_to_scan(
    *, manager: FileManager, confirm: bool
) -> None:
    """Scanning cannot publish a file while the owner is still deciding."""
    record = await manager.download_file(
        double(
            discord.Attachment,
            filename="pending.png",
            read=AsyncMock(return_value=b"pending"),
        ),
        "meme",
    )
    staged = record.file_path
    await manager.load_all_files()
    assert await manager.db.get_count_of_type("meme") == 0
    if confirm:
        assert await manager.add_file_to_db(record) is not None
    await manager.discard_pending_file(record)
    await manager.load_all_files()
    assert await manager.db.get_count_of_type("meme") == int(confirm)
    assert not staged.exists()
    assert record.file_path.exists() is confirm


@pytest.mark.parametrize("replacement", [b"new", b"longer replacement", b"duplicate"])
async def test_scan_replaces_content_identity(
    *,
    manager: FileManager,
    tmp_path: Path,
    replacement: bytes,
) -> None:
    """Same-path changes drop obsolete conversion/usage and deduplicate atomically."""
    source = tmp_path / "media" / "source.png"
    duplicate = source.with_name("duplicate.png")
    _ = source.write_bytes(b"old")
    _ = duplicate.write_bytes(b"duplicate")
    await manager.load_all_files()
    old_hash = hashlib.sha256(b"old").hexdigest()
    await manager.increment_send_count(old_hash, "guild")
    converted = tmp_path / "old_conversion.png"
    _ = converted.write_bytes(b"converted")
    _ = await manager.db.update_converted_file(old_hash, converted, "c" * 64, 9)
    _ = source.write_bytes(replacement)
    await manager.load_all_files()
    assert await manager.db.get_file_record_by_hash(old_hash) is None
    new_hash = hashlib.sha256(replacement).hexdigest()
    found = await manager.db.get_file_record_by_hash(new_hash)
    assert found is not None
    assert found.file_size == len(replacement)
    assert found.converted_path is None
    assert not converted.exists()
    assert new_hash in {
        record.file_hash
        for record in await manager.db.get_unsent_files("guild", "meme")
    }


@pytest.mark.parametrize("exists", [False, True])
async def test_scan_reconciles_missing_variants(
    *,
    manager: FileManager,
    tmp_path: Path,
    exists: bool,
) -> None:
    """A live conversion survives a missing original; two missing files do not."""
    source = tmp_path / "media" / "source.png"
    _ = source.write_bytes(b"source")
    await manager.load_all_files()
    file_hash = hashlib.sha256(b"source").hexdigest()
    converted = tmp_path / "converted.png"
    if exists:
        _ = converted.write_bytes(b"small")
    _ = await manager.db.update_converted_file(file_hash, converted, "c" * 64, 5)
    source.unlink()
    await manager.load_all_files()
    assert (await manager.db.get_file_record_by_hash(file_hash) is not None) is exists
    if exists:
        assert await manager.fetch_unsent_file("guild", "meme") is not None


@pytest.mark.parametrize("failure", ["none", "error", "committed_error", "cancel"])
async def test_conversion_publication_reconciles_failures(
    *,
    manager: FileManager,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    """A failed or cancelled update cannot orphan or delete a committed conversion."""
    source = tmp_path / "media" / "source.png"
    _ = source.write_bytes(b"source")
    await manager.load_all_files()
    record = await manager.db.get_file_record_by_path(source)
    assert record is not None
    async with manager.db.database.transaction_write("large") as conn:
        _ = await conn.execute(
            "UPDATE file_tracking SET file_size = ?", (MAX_FILE_SIZE + 1,)
        )
    output = tmp_path / "encoded.png"
    _ = output.write_bytes(b"small")
    monkeypatch.setattr(media_encoder, "compress_image", AsyncMock(return_value=output))
    original = manager.db.update_converted_file

    async def update(file_hash: str, path: Path, digest: str, size: int) -> None:
        if failure == "committed_error":
            _ = await original(file_hash, path, digest, size)
        if failure == "cancel":
            raise asyncio.CancelledError
        if failure != "none":
            msg = "publication failed"
            raise aiosqlite.OperationalError(msg)

    monkeypatch.setattr(manager.db, "update_converted_file", update)
    if failure == "none":
        assert await manager.compress_file_into_db(record) is None
    else:
        error = (
            asyncio.CancelledError
            if failure == "cancel"
            else aiosqlite.OperationalError
        )
        with pytest.raises(error):
            _ = await manager.compress_file_into_db(record)
    stored = await manager.db.get_file_record_by_hash(record.file_hash)
    assert stored is not None
    outputs = list((tmp_path / "converted").rglob("*.png"))
    assert outputs == ([stored.converted_path] if failure == "committed_error" else [])


@pytest.mark.parametrize("delete", [False, True])
async def test_conversion_coordinates_callers_and_deletion(
    *,
    manager: FileManager,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    delete: bool,
) -> None:
    """Waiting callers reuse publication; deletion removes the new conversion."""
    source = tmp_path / "media" / "source.png"
    _ = source.write_bytes(b"source")
    await manager.load_all_files()
    async with manager.db.database.transaction_write("large") as conn:
        _ = await conn.execute(
            "UPDATE file_tracking SET file_size = ?", (MAX_FILE_SIZE + 1,)
        )
    record = await manager.db.get_file_record_by_path(source)
    assert record is not None
    entered, release = asyncio.Event(), asyncio.Event()

    async def encode(
        path: Path, _target: int, *, output_dir: Path | None = None
    ) -> Path:
        assert output_dir is None
        entered.set()
        _ = await release.wait()
        output = path.with_name("encoded.png")
        _ = output.write_bytes(b"small")
        return output

    encoder = AsyncMock(side_effect=encode)
    monkeypatch.setattr(media_encoder, "compress_image", encoder)
    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        first = tasks.create_task(manager.compress_file_into_db(record))
        _ = await entered.wait()
        if delete:
            _ = tasks.create_task(manager.delete_file_record(record))
        else:
            _ = tasks.create_task(manager.compress_file_into_db(record))
        release.set()
    encoder.assert_awaited_once()
    assert first.result() is not None
    stored = await manager.db.get_file_record_by_hash(record.file_hash)
    assert (stored is None) is delete
    assert len(list((tmp_path / "converted").rglob("*.png"))) == int(not delete)


@pytest.mark.parametrize("existing", [False, True])
async def test_cancel_during_exclusive_open(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    existing: bool,
) -> None:
    """Wait for a late worker open, deleting only the output it actually owns."""
    path = tmp_path / "output"
    if existing:
        _ = path.write_bytes(b"keep")
    entered = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()
    # Fault injection at the worker boundary exercises the actual exclusive open.
    # pylint: disable-next=protected-access
    original = async_file_utils._write_exclusive  # pyright: ignore[reportPrivateUsage]

    def blocked_write(target: Path, data: bytes) -> None:
        _ = loop.call_soon_threadsafe(entered.set)
        assert release.wait(5)
        original(target, data)

    monkeypatch.setattr(async_file_utils, "_write_exclusive", blocked_write)
    task = asyncio.create_task(write_to_file_exclusive(path, b"new"))
    async with asyncio.timeout(5):
        _ = await entered.wait()
        _ = task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert path.exists() is existing
    if existing:
        assert path.read_bytes() == b"keep"


@pytest.mark.parametrize("committed", [False, True])
async def test_upload_publication_failure(
    *,
    manager: FileManager,
    monkeypatch: pytest.MonkeyPatch,
    committed: bool,
) -> None:
    """Discard rolls back rejected publication and preserves an ambiguous commit."""
    record = await manager.download_file(
        double(
            discord.Attachment,
            filename="upload.png",
            read=AsyncMock(return_value=b"source"),
        ),
        "meme",
    )
    original = manager.db.insert_file_record

    async def insert(candidate: FileRecord) -> None:
        if committed:
            await original(candidate)
        msg = "insert interrupted"
        raise aiosqlite.OperationalError(msg)

    monkeypatch.setattr(manager.db, "insert_file_record", insert)
    with pytest.raises(aiosqlite.OperationalError):
        _ = await manager.add_file_to_db(record)
    await manager.discard_pending_file(record)
    assert record.file_path.exists() is committed
    assert (
        await manager.db.get_file_record_by_hash(record.file_hash) is not None
    ) is committed


@pytest.mark.parametrize("stale", ["missing", "oversized"])
async def test_stale_conversion_is_repaired(
    *,
    manager: FileManager,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stale: str,
) -> None:
    """A stale converted pointer cannot suppress a new successful conversion."""
    source = tmp_path / "media" / "source.png"
    _ = source.write_bytes(b"source")
    await manager.load_all_files()
    async with manager.db.database.transaction_write("large") as conn:
        _ = await conn.execute(
            "UPDATE file_tracking SET file_size = ?", (MAX_FILE_SIZE + 1,)
        )
    record = await manager.db.get_file_record_by_path(source)
    assert record is not None
    old = tmp_path / "old.png"
    if stale == "oversized":
        with old.open("wb") as stream:
            _ = stream.truncate(MAX_FILE_SIZE + 1)
    _ = await manager.db.update_converted_file(record.file_hash, old, "c" * 64, 1)
    output = tmp_path / "encoded.png"
    _ = output.write_bytes(b"small")
    encoder = AsyncMock(return_value=output)
    monkeypatch.setattr(media_encoder, "compress_image", encoder)
    updated = await manager.compress_file_into_db(record)
    assert updated is not None
    assert updated.converted_path != old
    assert not old.exists()
    assert await manager.compress_file_into_db(record) == updated
    encoder.assert_awaited_once()
