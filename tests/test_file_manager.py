"""File workflows tested against real temporary storage and SQLite."""

import asyncio
import logging
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import aiosqlite
import discord
import pytest

import core.services.file_manager as manager_module
from config import MAX_FILE_SIZE
from core.db import Database
from core.models import FileRecord
from core.repositories import FileRepository
from core.services.delivery_service import LocalDeliveryService
from core.services.file_manager import FileManager
from main import FGPBot
from tests.doubles import InteractionHarness, double


@pytest.fixture(name="manager")
async def manager_fixture(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[FileManager]:
    """Confine discovery, conversion and persistence to a temporary directory."""
    media = tmp_path / "media"
    media.mkdir()
    monkeypatch.setattr(manager_module, "CATEGORY_MAP", {media: "meme"})
    monkeypatch.setattr(manager_module, "CONVERTED_DIR", tmp_path / "converted")
    db = Database(tmp_path / "test.db")
    await db.connect()
    try:
        yield FileManager(FileRepository(db))
    finally:
        await db.close()


async def test_scan_deduplicates_and_reconciles(
    *, manager: FileManager, tmp_path: Path
) -> None:
    """Repeated scans preserve one record per hash and remove missing originals."""
    media = tmp_path / "media"
    _ = (media / "first.png").write_bytes(b"same")
    _ = (media / "second.png").write_bytes(b"same")
    _ = (media / "skip_compressed.png").write_bytes(b"skip")
    await manager.load_all_files()
    assert await manager.db.get_count_of_type("meme") == 1
    await manager.load_all_files()
    assert await manager.db.get_count_of_type("meme") == 1
    (media / "first.png").unlink()
    (media / "second.png").unlink()
    await manager.load_all_files()
    assert await manager.db.get_count_of_type("meme") == 0


async def test_failed_download_preserves_existing_file(
    *, manager: FileManager, tmp_path: Path
) -> None:
    """A network failure before file creation must not unlink an existing path."""
    existing = tmp_path / "media" / "existing.png"
    _ = existing.write_bytes(b"keep")
    attachment = double(
        discord.Attachment,
        filename=existing.name,
        read=AsyncMock(side_effect=OSError("network failed")),
    )
    with pytest.raises(OSError, match="network failed"):
        _ = await manager.download_file(attachment, "meme")
    assert existing.read_bytes() == b"keep"


async def test_download_collision_then_add_and_lookup(
    *, manager: FileManager, tmp_path: Path
) -> None:
    """An upload collision allocates a new filename without repeating the download."""
    existing = tmp_path / "media" / "image.png"
    _ = existing.write_bytes(b"keep")
    read = AsyncMock(return_value=b"new")
    attachment = double(discord.Attachment, filename="image.png", read=read)
    record = await manager.download_file(attachment, "meme")
    assert record.file_path.name == "image_2.png"
    assert existing.read_bytes() == b"keep"
    read.assert_awaited_once()
    assert await manager.add_file_to_db(record) == record
    found = await manager.find_file(record.file_hash, "meme")
    assert found is not None
    assert found.file_path == record.file_path
    assert await manager.find_file(record.file_hash, "private") is None
    assert await manager.find_file("image_2", "meme") is not None
    assert await manager.find_file("missing", "meme") is None
    assert await manager.check_file_size(record.file_path) == (3, True)
    assert await manager.fetch_unsent_file("guild", "meme") is not None
    await manager.increment_send_count(record.file_hash, "guild")
    assert await manager.fetch_unsent_file("guild", "meme") is None
    await manager.delete_file_record(record)
    assert await manager.db.get_file_record_by_hash(record.file_hash) is None
    assert not record.file_path.exists()


async def test_duplicate_upload_preserves_stored_copy(*, manager: FileManager) -> None:
    """Deduplication removes only the redundant new file."""
    attachment = double(
        discord.Attachment, filename="same.png", read=AsyncMock(return_value=b"same")
    )
    first = await manager.download_file(attachment, "meme")
    _ = await manager.add_file_to_db(first)
    second = await manager.download_file(attachment, "meme")
    stored = await manager.add_file_to_db(second)
    assert stored is not None
    assert stored.file_path == first.file_path
    assert first.file_path.exists()
    assert not second.file_path.exists()


async def test_conversion_lifecycle(
    *, manager: FileManager, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Conversion metadata references the retained converted output."""
    source = tmp_path / "media" / "large.png"
    _ = source.write_bytes(b"original")
    record = FileRecord(
        file_path=source,
        file_hash="large",
        file_size=MAX_FILE_SIZE + 1,
        category="meme",
        created_at=datetime.now(UTC),
    )
    await manager.db.insert_file_record(record)

    async def compress(path: Path, _target: int) -> Path:
        output = path.with_stem(path.stem + "_compressed")
        _ = output.write_bytes(b"small")
        return output

    monkeypatch.setattr(manager_module, "compress_image", compress)
    await manager.compress_all_large_files()
    converted = await manager.db.get_file_record_by_hash(record.file_hash)
    assert converted is not None
    assert converted.converted_size == 5
    assert converted.converted_path is not None
    assert converted.converted_path.read_bytes() == b"small"
    assert await manager.compress_file_into_db(converted) == converted
    await manager.delete_original_file(converted)
    assert not source.exists()
    await manager.load_all_files()
    assert await manager.db.get_file_record_by_hash("large") is not None
    await manager.delete_file_record(converted)
    assert not converted.converted_path.exists()


async def test_invalid_and_missing_uploads(
    *, manager: FileManager, tmp_path: Path
) -> None:
    """Invalid categories and missing files cannot be inserted."""
    attachment = double(discord.Attachment, filename="x.png")
    with pytest.raises(ValueError, match="category"):
        _ = await manager.download_file(attachment, "unknown")
    record = FileRecord(
        file_path=tmp_path / "missing",
        file_hash="missing",
        file_size=1,
        category="unknown",
        created_at=datetime.now(UTC),
    )
    assert await manager.add_file_to_db(record) is None
    record.category = "meme"
    assert await manager.add_file_to_db(record) is None
    assert await manager.compress_file(record) is None
    await manager.delete_original_file(record)
    await manager.try_unlink(record.file_path)


async def test_delete_failure_preserves_metadata(
    *, manager: FileManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A permission failure must not remove the only index of a retained file."""
    attachment = double(
        discord.Attachment, filename="keep.png", read=AsyncMock(return_value=b"keep")
    )
    record = await manager.download_file(attachment, "meme")
    _ = await manager.add_file_to_db(record)
    monkeypatch.setattr(
        manager_module, "remove_file", AsyncMock(side_effect=PermissionError("busy"))
    )
    with pytest.raises(PermissionError, match="busy"):
        await manager.delete_file_record(record)
    stored = await manager.db.get_file_record_by_hash(record.file_hash)
    assert stored is not None
    assert stored.file_path == record.file_path
    assert record.file_path.exists()


async def test_parallel_duplicate_adds_keep_one_canonical_record(
    *, manager: FileManager
) -> None:
    """Simultaneous identical uploads both resolve to one stored file."""
    attachment = double(
        discord.Attachment, filename="same.png", read=AsyncMock(return_value=b"same")
    )
    first, second = await asyncio.gather(
        manager.download_file(attachment, "meme"),
        manager.download_file(attachment, "meme"),
    )
    results = await asyncio.gather(
        manager.add_file_to_db(first), manager.add_file_to_db(second)
    )
    assert results[0] is not None
    assert results[1] is not None
    assert results[0].file_hash == results[1].file_hash
    assert results[0].file_path == results[1].file_path
    assert results[0].file_path.exists()
    assert await manager.db.get_count_of_type("meme") == 1
    assert first.file_path.exists() != second.file_path.exists()


@pytest.mark.parametrize("cancelled", [False, True])
async def test_interrupted_accounting_is_reconciled_before_another_delivery(
    *, manager: FileManager, monkeypatch: pytest.MonkeyPatch, cancelled: bool
) -> None:
    """A completed upload cannot be selected again after a database failure."""
    record = await manager.download_file(
        double(
            discord.Attachment,
            filename="image.png",
            read=AsyncMock(return_value=b"image"),
        ),
        "meme",
    )
    _ = await manager.add_file_to_db(record)
    service = LocalDeliveryService(
        double(FGPBot, file_manager=manager),
        logging.getLogger("tests.delivery"),
        lambda _guild: "",
    )
    message = double(discord.WebhookMessage, guild=None, edit=AsyncMock())
    first, second = InteractionHarness(), InteractionHarness()
    persist = manager.db.increment_send_count
    error = asyncio.CancelledError if cancelled else aiosqlite.OperationalError
    monkeypatch.setattr(
        manager.db, "increment_send_count", AsyncMock(side_effect=error("interrupted"))
    )
    with pytest.raises(error, match="interrupted"):
        await service.send_random_file(first.interaction, message, "guild", "meme")
    first.channel_send.assert_awaited_once()
    monkeypatch.setattr(manager.db, "increment_send_count", persist)
    await service.send_random_file(second.interaction, message, "guild", "meme")
    second.channel_send.assert_not_awaited()
    assert await manager.db.get_unsent_files("guild", "meme") == []
