"""File workflows tested against real temporary storage and SQLite."""

import asyncio
import logging
import random
import threading
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import aiohttp
import aiosqlite
import discord
import pytest

import core.services.file_manager as manager_module
from cogs.local_cog import LocalCog
from cogs.views.decision import DecisionView
from config import MAX_FILE_SIZE
from core.db import Database
from core.exceptions import FileTooLargeError, MediaError, NoReadyFileError
from core.models import FileConversion, FileRecord
from core.models.enums import MediaChoice
from core.repositories import FileRepository
from core.services.delivery_service import LocalDeliveryService
from core.services.file_manager import FileManager
from main import FGPBot
from tests.doubles import InteractionHarness, double
from tests.test_cogs import invoke
from utils import remove_file, touch_file_exclusive
from utils.media import compression as media_encoder
from utils.media.errors import PreparationError


async def test_oversized_replacement_preserves_usable_conversion(
    *, manager: FileManager, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An encode above a stricter delivery limit cannot replace existing metadata."""
    source = tmp_path / "media" / "source.png"
    _ = source.write_bytes(b"original")
    await manager.load_all_files()
    record = await manager.db.get_file_record_by_path(source)
    assert record is not None
    working = tmp_path / "working.png"
    _ = working.write_bytes(b"ready")
    _ = await manager.db.update_converted_file(record.file_hash, working, "old", 5)
    candidate = tmp_path / "oversize.png"
    _ = candidate.write_bytes(b"too large")
    monkeypatch.setattr(
        media_encoder, "compress_image", AsyncMock(return_value=candidate)
    )

    with pytest.raises(FileTooLargeError) as error:
        _ = await manager.compress_file_into_db(record, 4)
    assert error.value.size_bytes == 9
    assert error.value.original_size == 8
    assert not candidate.exists()
    assert working.read_bytes() == b"ready"
    assert source.read_bytes() == b"original"
    current = await manager.db.get_file_record_by_hash(record.file_hash)
    assert current is not None
    assert current.converted_path == working


async def test_random_preparation_skips_recent_oversize_in_same_budget(
    *, manager: FileManager, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Reconsider a recently oversized file only for a different limit."""
    source = tmp_path / "media" / "source.png"
    _ = source.write_bytes(b"original")
    await manager.load_all_files()
    encode = AsyncMock(side_effect=FileTooLargeError(6, 4))
    monkeypatch.setattr(manager, "compress_file_into_db", encode)
    with pytest.raises(NoReadyFileError, match="preparation attempt"):
        _ = await manager.fetch_unsent_file("guild", "meme", target_size=4)
    with pytest.raises(NoReadyFileError, match="recent attempts"):
        _ = await manager.fetch_unsent_file("guild", "meme", target_size=4)
    encode.assert_awaited_once()
    with pytest.raises(NoReadyFileError, match="preparation attempt"):
        _ = await manager.fetch_unsent_file("guild", "meme", target_size=5)
    assert encode.await_count == 2


async def test_keep_original_survives_expired_final_status(
    *, manager: FileManager, tmp_path: Path
) -> None:
    """Publishing the original survives failure to display the final confirmation."""
    cog = LocalCog(double(FGPBot, file_manager=manager, emojis=[], owner_id=123))
    harness = InteractionHarness()
    harness.interaction.filesize_limit = 4
    original = b"original attachment"

    async def edit(**kwargs: object) -> discord.InteractionMessage:
        view = kwargs.get("view")
        if isinstance(view, DecisionView):
            labels = {
                item.label
                for item in view.children
                if isinstance(item, discord.ui.Button)
            }
            assert labels == {"Compress", "Keep original", "Cancel"}
            assert "This dialog expires" in str(kwargs.get("content"))
            await view.complete(harness.interaction, MediaChoice.KEEP)
        elif "Original saved" in str(kwargs.get("content", "")):
            response = double(aiohttp.ClientResponse, status=404, reason="Not Found")
            msg = "Expired interaction"
            raise discord.NotFound(response, msg)
        return message

    edit_message = AsyncMock(side_effect=edit)
    message = double(discord.InteractionMessage, guild=None, edit=edit_message)
    harness.edit_original.return_value = message
    attachment = double(
        discord.Attachment,
        filename="original.png",
        read=AsyncMock(return_value=original),
    )
    await invoke(
        cog.add_file, cog, harness.interaction, file=attachment, category="meme"
    )
    stored = await manager.db.get_file_record_by_path(tmp_path / "media/original.png")
    assert stored is not None
    assert stored.file_path.read_bytes() == original
    assert stored.conversion is None
    assert edit_message.await_count == 3
    harness.followup.assert_not_awaited()
    harness.channel_send.assert_not_awaited()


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
    with pytest.raises(MediaError, match="download_failed"):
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
    assert record.file_path.name == "image.png"
    assert existing.read_bytes() == b"keep"
    read.assert_awaited_once()
    assert await manager.add_file_to_db(record) == record
    assert record.file_path.name == "image_2.png"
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


async def test_converted_hash_wins_over_matching_filename(
    *, manager: FileManager, tmp_path: Path, sample_file_record: FileRecord
) -> None:
    """An exact conversion hash takes precedence over a partial filename match."""
    sample_file_record.conversion = FileConversion(
        file_path=tmp_path / "converted.png", file_hash="converted-hash", file_size=2
    )
    other = FileRecord(
        file_path=tmp_path / "converted-hash-other.png",
        file_hash="other-hash",
        file_size=5,
        category="meme",
        created_at=sample_file_record.created_at,
    )
    await manager.db.insert_file_records(iter((sample_file_record, other)))
    found = await manager.find_file("converted-hash", "meme")
    assert found is not None
    assert found.file_hash == sample_file_record.file_hash
    assert found.conversion == sample_file_record.conversion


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

    async def compress(
        path: Path, _target: int, *, output_dir: Path | None = None
    ) -> Path:
        assert output_dir is None
        output = path.with_stem(path.stem + "_compressed")
        _ = output.write_bytes(b"small")
        return output

    monkeypatch.setattr(media_encoder, "compress_image", compress)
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
        category="meme",
        created_at=datetime.now(UTC),
    )
    assert await manager.add_file_to_db(record) is None
    with pytest.raises(PreparationError, match="source_missing"):
        _ = await manager.compress_file(record)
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


@pytest.mark.parametrize("stage", ["hash_file", "get_file_size", "failed_hash"])
async def test_cancelled_conversion_removes_owned_output(
    *, manager: FileManager, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, stage: str
) -> None:
    """Cancellation during metadata extraction leaves no orphaned conversion."""
    record = await manager.download_file(
        double(
            discord.Attachment,
            filename="source.png",
            read=AsyncMock(return_value=b"source"),
        ),
        "meme",
    )
    temporary = record.file_path.with_name("temporary.png")
    _ = temporary.write_bytes(b"converted")
    monkeypatch.setattr(
        media_encoder, "compress_image", AsyncMock(return_value=temporary)
    )
    started = asyncio.Event()
    release = asyncio.Event()

    async def metadata(_path: Path) -> str | int:
        started.set()
        _ = await release.wait()
        if stage == "failed_hash":
            msg = "hash failed during cancellation"
            raise OSError(msg)
        return "hash" if stage == "hash_file" else 9

    monkeypatch.setattr(
        manager_module, "hash_file" if stage == "failed_hash" else stage, metadata
    )
    task = asyncio.create_task(manager.compress_file(record))
    async with asyncio.timeout(5):
        _ = await started.wait()
        _ = task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            _ = await task
    assert record.file_path.read_bytes() == b"source"
    assert not temporary.exists()
    assert not list((tmp_path / "converted").rglob("*.png"))


@pytest.mark.parametrize("converted", [False, True])
async def test_ready_file_after_four_large_candidates_is_selected(
    *,
    manager: FileManager,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    converted: bool,
) -> None:
    """The compression budget never hides an already deliverable candidate."""
    records = [
        FileRecord(
            file_path=tmp_path / f"{index}.png",
            file_hash=str(index),
            file_size=MAX_FILE_SIZE + 1,
            category="meme",
            created_at=datetime.now(UTC),
        )
        for index in range(5)
    ]
    ready = records[-1]
    if converted:
        ready.conversion = FileConversion(
            file_path=tmp_path / "small.png", file_hash="small", file_size=10
        )
        assert ready.converted_path is not None
        _ = ready.converted_path.write_bytes(b"small")
    else:
        ready.file_size = 10
        _ = ready.file_path.write_bytes(b"small")
    monkeypatch.setattr(manager.db, "get_unsent_files", AsyncMock(return_value=records))

    def retain_order(_records: list[FileRecord]) -> None:
        pass

    monkeypatch.setattr(random, "shuffle", retain_order)
    compress = AsyncMock(return_value=None)
    monkeypatch.setattr(manager, "compress_file_into_db", compress)
    assert await manager.fetch_unsent_file("guild", "meme") == ready
    compress.assert_not_awaited()


@pytest.mark.parametrize("disk", [False, True])
async def test_delete_database_failure_is_visible_and_retryable(
    *, manager: FileManager, disk: bool
) -> None:
    """A real SQLite rejection is an error; retry tolerates previously removed files."""
    record = await manager.download_file(
        double(
            discord.Attachment,
            filename="source.png",
            read=AsyncMock(return_value=b"source"),
        ),
        "meme",
    )
    _ = await manager.add_file_to_db(record)
    async with manager.db.database.transaction_write("reject_delete") as connection:
        _ = await connection.execute(
            """CREATE TRIGGER reject_delete BEFORE DELETE ON file_tracking
            BEGIN SELECT RAISE(ABORT, 'delete blocked'); END"""
        )
    operation = (
        manager.delete_file_record(record)
        if disk
        else manager.db.delete_file_record_by_hash(record.file_hash)
    )
    with pytest.raises(aiosqlite.IntegrityError, match="delete blocked"):
        _ = await operation
    assert await manager.db.get_file_record_by_hash(record.file_hash) is not None
    assert record.file_path.exists() is not disk
    async with manager.db.database.transaction_write("allow_delete") as connection:
        _ = await connection.execute("DROP TRIGGER reject_delete")
    await manager.delete_file_record(record)
    assert await manager.db.get_file_record_by_hash(record.file_hash) is None
    assert not await manager.db.delete_file_record_by_hash(record.file_hash)


@pytest.mark.parametrize("stage", ["reservation", "move"])
async def test_cancelled_conversion_waits_for_filesystem_work(
    *, manager: FileManager, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, stage: str
) -> None:
    """Cleanup happens after the active worker finishes, preserving unrelated files."""
    record = await manager.download_file(
        double(
            discord.Attachment,
            filename="source.png",
            read=AsyncMock(return_value=b"source"),
        ),
        "meme",
    )
    temporary = record.file_path.with_name("temporary.png")
    _ = temporary.write_bytes(b"converted")
    unrelated = tmp_path / "converted" / "meme" / "source_compressed.png"
    unrelated.parent.mkdir(parents=True)
    _ = unrelated.write_bytes(b"keep")
    monkeypatch.setattr(
        media_encoder, "compress_image", AsyncMock(return_value=temporary)
    )
    started = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()
    replace = Path.replace

    def blocked_replace(path: Path, target: Path) -> Path:
        _ = loop.call_soon_threadsafe(started.set)
        assert release.wait(5), "worker release timed out"
        return replace(path, target)

    async def blocked_touch(path: Path) -> None:
        await touch_file_exclusive(path)
        started.set()
        assert await asyncio.to_thread(release.wait, 5), "reservation release timed out"

    if stage == "move":
        monkeypatch.setattr(Path, "replace", blocked_replace)
    else:
        monkeypatch.setattr(manager_module, "touch_file_exclusive", blocked_touch)
    task = asyncio.create_task(manager.compress_file(record))
    try:
        async with asyncio.timeout(5):
            _ = await started.wait()
            _ = task.cancel()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                _ = await task
    finally:
        release.set()
    assert record.file_path.read_bytes() == b"source"
    assert unrelated.read_bytes() == b"keep"
    assert not temporary.exists()
    assert list(unrelated.parent.iterdir()) == [unrelated]


@pytest.mark.parametrize("stage", ["replace", "hash_file", "get_file_size"])
async def test_failed_conversion_cleans_intermediate_files(
    *, manager: FileManager, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, stage: str
) -> None:
    """A failed move or metadata read releases both reserved and temporary paths."""
    record = await manager.download_file(
        double(
            discord.Attachment,
            filename="source.png",
            read=AsyncMock(return_value=b"source"),
        ),
        "meme",
    )
    temporary = record.file_path.with_name("temporary.png")
    _ = temporary.write_bytes(b"converted")
    monkeypatch.setattr(
        media_encoder, "compress_image", AsyncMock(return_value=temporary)
    )

    def fail_replace(_path: Path, _target: Path) -> Path:
        raise PermissionError(stage)

    if stage == "replace":
        monkeypatch.setattr(Path, "replace", fail_replace)
    else:
        monkeypatch.setattr(
            manager_module, stage, AsyncMock(side_effect=OSError(stage))
        )
    with pytest.raises(OSError, match=stage):
        _ = await manager.compress_file(record)
    assert record.file_path.read_bytes() == b"source"
    assert not temporary.exists()
    assert not list((tmp_path / "converted").rglob("*.png"))


@pytest.mark.parametrize("count", [1, 5])
async def test_unready_files_report_preparation_failure(
    *, manager: FileManager, monkeypatch: pytest.MonkeyPatch, count: int
) -> None:
    """Exhausted preparation and an empty library are different user outcomes."""
    records = [
        FileRecord(
            file_path=Path(f"{index}.png"),
            file_hash=str(index),
            file_size=MAX_FILE_SIZE + 1,
            category="meme",
            created_at=datetime.now(UTC),
        )
        for index in range(count)
    ]
    monkeypatch.setattr(manager.db, "get_unsent_files", AsyncMock(return_value=records))
    compress = AsyncMock(return_value=None)
    monkeypatch.setattr(manager, "compress_file_into_db", compress)
    with pytest.raises(NoReadyFileError, match="Unsent files exist") as error:
        _ = await manager.fetch_unsent_file("guild", "meme")
    assert compress.await_count == min(count, 4)
    assert ("More candidates remain" in str(error.value)) is (count > 4)
    service = LocalDeliveryService(
        double(FGPBot, file_manager=manager),
        logging.getLogger("tests.delivery"),
        lambda _guild: "",
    )
    edit = AsyncMock()
    harness = InteractionHarness()
    await service.send_random_file(
        harness.interaction, double(discord.WebhookMessage, edit=edit), "guild", "meme"
    )
    harness.channel_send.assert_not_awaited()
    assert "Unsent files exist" in str(edit.call_args)


async def test_partial_disk_delete_can_be_completed_on_retry(
    *, manager: FileManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Failure removing the second copy retains metadata and permits retry."""
    record = await manager.download_file(
        double(
            discord.Attachment,
            filename="source.png",
            read=AsyncMock(return_value=b"source"),
        ),
        "meme",
    )
    converted = record.file_path.parent.parent / "converted.png"
    _ = converted.write_bytes(b"small")
    record.conversion = FileConversion(
        file_path=converted, file_hash="small", file_size=5
    )
    _ = await manager.add_file_to_db(record)

    async def fail_second(path: Path) -> None:
        if path == converted:
            msg = "converted copy busy"
            raise PermissionError(msg)
        await remove_file(path)

    monkeypatch.setattr(manager_module, "remove_file", fail_second)
    with pytest.raises(PermissionError, match="converted copy busy"):
        await manager.delete_file_record(record)
    assert not record.file_path.exists()
    assert converted.exists()
    assert await manager.db.get_file_record_by_hash(record.file_hash) is not None
    monkeypatch.setattr(manager_module, "remove_file", remove_file)
    await manager.delete_file_record(record)
    assert not converted.exists()
    assert await manager.db.get_file_record_by_hash(record.file_hash) is None
