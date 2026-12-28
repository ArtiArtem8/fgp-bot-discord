"""Delivery workflows preserve limits, response fields, and usage accounting."""

import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import override
from unittest.mock import AsyncMock

import aiohttp
import discord
import pytest

from config import MAX_FILE_SIZE
from core.exceptions import FileTooLargeError, MediaError, MediaFailure
from core.models import FileConversion, FileRecord
from core.models.enums import MediaChoice
from core.repositories import FileRepository
from core.services.delivery_service import LocalDeliveryService
from core.services.file_manager import FileManager
from tests.doubles import InteractionHarness, double
from utils.media.errors import PreparationError, PreparationFailure


@dataclass(slots=True)
class Delivery:
    """Keep each test's service and external boundary handles together."""

    service: LocalDeliveryService
    manager: FileManager
    harness: InteractionHarness


@pytest.fixture(name="delivery")
def delivery_fixture() -> Delivery:
    """Create a service with only Discord and file-management effects mocked."""
    manager = double(FileManager, db=double(FileRepository))
    service = LocalDeliveryService(
        lambda: manager, logging.getLogger("tests.delivery"), lambda _guild: "emoji"
    )
    return Delivery(service, manager, InteractionHarness())


class Decision(discord.ui.View):
    """A completed decision, preserving the view interface without clock delays."""

    def __init__(self, *, choice: MediaChoice | None) -> None:
        """Create a completed choice for the delivery workflow."""
        super().__init__()
        self.choice: MediaChoice | None = choice

    @override
    async def wait(self) -> bool:
        return self.choice is None


@pytest.mark.parametrize("accepted", [False, True])
async def test_identifier_offers_gif_conversion_only_after_size_failure(
    *,
    delivery: Delivery,
    tmp_path: Path,
    sample_file_record: FileRecord,
    monkeypatch: pytest.MonkeyPatch,
    accepted: bool,
) -> None:
    """Only consent permits the alternate container and sends the MP4 variant."""
    record = sample_file_record
    record.file_path = tmp_path / "source.gif"
    record.file_size = record.file_path.write_bytes(b"oversized gif")
    mp4 = tmp_path / "encoded.mp4"
    _ = mp4.write_bytes(b"mp4")
    ready = record.model_copy(
        update={
            "conversion": FileConversion(file_path=mp4, file_hash="mp4", file_size=3)
        }
    )
    delivery.harness.interaction.filesize_limit = 4
    monkeypatch.setattr(delivery.manager, "find_file", AsyncMock(return_value=record))
    compress = AsyncMock(side_effect=[FileTooLargeError(7, 4), ready])
    monkeypatch.setattr(delivery.manager, "compress_file_into_db", compress)

    def choose(_actor: int, *choices: MediaChoice) -> Decision:
        if MediaChoice.MP4 in choices:
            assert choices == (MediaChoice.MP4, MediaChoice.CANCEL)
            return Decision(choice=MediaChoice.MP4 if accepted else MediaChoice.CANCEL)
        return Decision(choice=MediaChoice.COMPRESS)

    await delivery.service.send_file_by_identifier(
        delivery.harness.interaction,
        "hash",
        "meme",
        view_factory=choose,
    )
    if accepted:
        assert compress.await_args is not None
        assert compress.await_args.kwargs["gif_to_mp4"] is True
        delivery.harness.channel_send.assert_awaited_once()
        assert delivery.harness.channel_send.call_args is not None
        upload = delivery.harness.channel_send.call_args.kwargs["file"]
        assert isinstance(upload, discord.File)
        assert upload.filename == "mp4.mp4"
    else:
        compress.assert_awaited_once()
        delivery.harness.channel_send.assert_not_awaited()


async def test_add_can_keep_gif_when_both_encodes_fail(
    *,
    delivery: Delivery,
    sample_file_record: FileRecord,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The original remains publishable after an explicit alternate also fails."""
    record = sample_file_record
    record.file_path = tmp_path / "original.gif"
    record.file_size = record.file_path.write_bytes(b"original gif")
    delivery.harness.interaction.filesize_limit = 4
    compress = AsyncMock(
        side_effect=[
            FileTooLargeError(7, 4),
            PreparationError(PreparationFailure.ENCODING_FAILED),
        ]
    )
    add = AsyncMock(return_value=record)
    monkeypatch.setattr(delivery.manager, "compress_file", compress)
    monkeypatch.setattr(delivery.manager, "add_file_to_db", add)
    selections = iter((MediaChoice.COMPRESS, MediaChoice.MP4, MediaChoice.KEEP))

    def choose(_actor: int, *choices: MediaChoice) -> Decision:
        choice = next(selections)
        assert choice in choices
        return Decision(choice=choice)

    await delivery.service.add_file_flow(
        delivery.harness.interaction, record, view_factory=choose
    )
    assert record.conversion is None
    assert record.file_path.read_bytes() == b"original gif"
    assert compress.await_count == 2
    add.assert_awaited_once_with(record)
    delivery.harness.channel_send.assert_not_awaited()


async def test_edit_preserves_omitted_fields_and_input_embed(
    *, delivery: Delivery
) -> None:
    """An omitted field is preserved; an explicit None clears it."""
    interaction = delivery.harness.interaction
    edit = delivery.harness.edit_original
    await delivery.service.edit_status(interaction, content="status")
    assert edit.call_args is not None
    assert edit.call_args.kwargs["content"] == "status emoji"
    assert "view" not in edit.call_args.kwargs
    await delivery.service.edit_status(interaction, content=None, view=None)
    assert edit.call_args is not None
    assert edit.call_args.kwargs["content"] is None
    assert edit.call_args.kwargs["view"] is None
    embed = discord.Embed(title="Original")
    await delivery.service.edit_status(interaction, embed=embed)
    assert edit.call_args is not None
    assert "content" not in edit.call_args.kwargs
    decorated = edit.call_args.kwargs["embed"]
    assert isinstance(decorated, discord.Embed)
    assert decorated.fields[0].value == "emoji"
    assert not embed.fields


@pytest.mark.parametrize(
    "scenario", [(False, False), (False, True), (True, False), (True, True)]
)
async def test_usage_count_changes_only_after_success(
    *,
    delivery: Delivery,
    tmp_path: Path,
    sample_file_record: FileRecord,
    monkeypatch: pytest.MonkeyPatch,
    scenario: tuple[bool, bool],
) -> None:
    """A failed upload cannot mark a file as sent for its guild."""
    direct_message, send_fails = scenario
    source = tmp_path / "image.png"
    _ = source.write_bytes(b"image")
    sample_file_record.file_path = source
    monkeypatch.setattr(
        delivery.manager,
        "fetch_unsent_file",
        AsyncMock(return_value=sample_file_record),
    )
    increment = AsyncMock()
    monkeypatch.setattr(delivery.manager, "increment_send_count", increment)
    interaction = delivery.harness.interaction
    scope = str(interaction.guild_id)
    if direct_message:
        interaction.guild_id = None
        interaction.channel = double(
            discord.DMChannel, send=delivery.harness.channel_send
        )
        scope = f"user_{interaction.user.id}"
    if send_fails:
        delivery.harness.channel_send.side_effect = OSError("upload failed")
    await delivery.service.send_random_file(interaction, "meme")
    if send_fails:
        increment.assert_not_awaited()
    else:
        increment.assert_awaited_once_with(sample_file_record.file_hash, scope)


# Explicit event handles keep the concurrency regression deterministic.
# pylint: disable-next=too-many-locals
async def test_concurrent_random_requests_select_distinct_files(
    *, delivery: Delivery, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Selection and accounting remain serialized while the upload is pending."""
    records: list[FileRecord] = []
    for name in ("first", "second"):
        path = tmp_path / name
        _ = await asyncio.to_thread(path.write_bytes, b"image")
        records.append(
            FileRecord(
                file_path=path,
                file_hash=name,
                file_size=5,
                category="meme",
                created_at=datetime(2026, 1, 1, tzinfo=UTC),
            )
        )
    sent: set[str] = set()
    uploaded: list[str] = []
    first_upload = asyncio.Event()
    release_upload = asyncio.Event()
    second_started = asyncio.Event()

    async def fetch(
        _guild: str,
        _category: str,
        *,
        target_size: int,
        excluded_hashes: set[str] | None,
    ) -> FileRecord | None:
        assert target_size == MAX_FILE_SIZE
        assert excluded_hashes is None
        return next(
            (record for record in records if record.file_hash not in sent), None
        )

    async def increment(file_hash: str, _guild: str) -> None:
        sent.add(file_hash)

    async def upload(*, file: discord.File, **_kwargs: object) -> None:
        uploaded.append(file.filename)
        first_upload.set()
        _ = await release_upload.wait()

    async def second_request() -> None:
        second_started.set()
        await delivery.service.send_random_file(delivery.harness.interaction, "meme")

    monkeypatch.setattr(delivery.manager, "fetch_unsent_file", fetch)
    monkeypatch.setattr(delivery.manager, "increment_send_count", increment)
    delivery.harness.channel_send.side_effect = upload
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        _ = tasks.create_task(
            delivery.service.send_random_file(delivery.harness.interaction, "meme")
        )
        _ = await first_upload.wait()
        _ = tasks.create_task(second_request())
        _ = await second_started.wait()
        release_upload.set()
    assert uploaded == ["first", "second"]
    assert sent == {"first", "second"}


async def test_failed_success_notice_does_not_lose_delivery_accounting(
    *, delivery: Delivery, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An uploaded file remains sent even if its ephemeral status has expired."""
    path = tmp_path / "image"
    _ = await asyncio.to_thread(path.write_bytes, b"image")
    record = FileRecord(
        file_path=path,
        file_hash="hash",
        file_size=5,
        category="meme",
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    monkeypatch.setattr(
        delivery.manager, "fetch_unsent_file", AsyncMock(return_value=record)
    )
    increment = AsyncMock()
    monkeypatch.setattr(delivery.manager, "increment_send_count", increment)
    error = discord.NotFound(
        double(aiohttp.ClientResponse, status=404, reason="gone"),
        {"code": 10062, "message": "Unknown interaction"},
    )
    delivery.harness.edit_original.side_effect = [None, error]
    await delivery.service.send_random_file(delivery.harness.interaction, "meme")
    delivery.harness.channel_send.assert_awaited_once()
    increment.assert_awaited_once_with(
        "hash", str(delivery.harness.interaction.guild_id)
    )


@pytest.mark.parametrize("failure", [None, RuntimeError("database failed")])
async def test_missing_or_failed_random_lookup(
    *, delivery: Delivery, monkeypatch: pytest.MonkeyPatch, failure: Exception | None
) -> None:
    """Empty or failing searches notify the user without attempting an upload."""
    monkeypatch.setattr(
        delivery.manager,
        "fetch_unsent_file",
        AsyncMock(return_value=None, side_effect=failure),
    )
    await delivery.service.send_random_file(delivery.harness.interaction, "meme")
    delivery.harness.channel_send.assert_not_awaited()


async def test_actual_size_limit(*, delivery: Delivery, tmp_path: Path) -> None:
    """Disk size is checked even when stale metadata claims a smaller file."""
    source = tmp_path / "oversize"
    with source.open("wb") as stream:
        _ = stream.truncate(MAX_FILE_SIZE + 1)
    assert not await delivery.service.send_file(delivery.harness.interaction, source)
    delivery.harness.channel_send.assert_not_awaited()
    assert not await delivery.service.send_file(delivery.harness.interaction, None)


async def test_unreadable_delivery_reports_a_private_storage_error(
    *, delivery: Delivery, tmp_path: Path
) -> None:
    """A path that cannot be opened must never leave a false sending status."""
    statuses: list[object] = []

    async def edit(**fields: object) -> None:
        statuses.append(fields.get("content"))

    delivery.harness.edit_original.side_effect = edit
    assert not await delivery.service.send_file(delivery.harness.interaction, tmp_path)
    assert "could not be read" in str(statuses[-1])
    delivery.harness.channel_send.assert_not_awaited()


@pytest.mark.parametrize("choice", [None, MediaChoice.CANCEL, MediaChoice.COMPRESS])
async def test_identifier_decisions(
    *,
    delivery: Delivery,
    sample_file_record: FileRecord,
    monkeypatch: pytest.MonkeyPatch,
    choice: MediaChoice | None,
    tmp_path: Path,
) -> None:
    """Timeouts, cancellation and compression route to their intended effects."""
    sample_file_record.file_size = MAX_FILE_SIZE + 1
    sample_file_record.file_path = tmp_path / "source.png"
    _ = sample_file_record.file_path.write_bytes(b"media")
    monkeypatch.setattr(
        delivery.manager, "find_file", AsyncMock(return_value=sample_file_record)
    )
    compress = AsyncMock(return_value=None)
    monkeypatch.setattr(delivery.manager, "compress_file_into_db", compress)

    def options(_actor: int, *_choices: MediaChoice) -> Decision:
        return Decision(choice=choice)

    await delivery.service.send_file_by_identifier(
        delivery.harness.interaction,
        "hash",
        "meme",
        view_factory=options,
    )
    if choice is MediaChoice.COMPRESS:
        compress.assert_awaited_once()
    else:
        compress.assert_not_awaited()


async def test_missing_confirmation_panel_blocks_conversion(
    *,
    delivery: Delivery,
    sample_file_record: FileRecord,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """An unavailable decision panel can never act as consent to compress."""
    source = tmp_path / "original.png"
    sample_file_record.file_size = source.write_bytes(b"oversized")
    sample_file_record.file_path = source
    delivery.harness.interaction.filesize_limit = 4
    delivery.harness.edit_original.side_effect = [None, TimeoutError()]
    monkeypatch.setattr(
        delivery.manager, "find_file", AsyncMock(return_value=sample_file_record)
    )
    compress = AsyncMock()
    monkeypatch.setattr(delivery.manager, "compress_file_into_db", compress)
    view = Decision(choice=MediaChoice.COMPRESS)

    def options(_actor: int, *_choices: MediaChoice) -> Decision:
        return view

    with pytest.raises(MediaError) as failure:
        await delivery.service.send_file_by_identifier(
            delivery.harness.interaction, "hash", "meme", view_factory=options
        )
    assert failure.value.reason is MediaFailure.STATUS_UNAVAILABLE
    assert view.is_finished()
    compress.assert_not_awaited()
    delivery.harness.channel_send.assert_not_awaited()


@pytest.mark.parametrize(
    "choice", [None, MediaChoice.CANCEL, MediaChoice.KEEP, MediaChoice.COMPRESS]
)
async def test_add_oversized_file_decisions(
    *,
    delivery: Delivery,
    sample_file_record: FileRecord,
    monkeypatch: pytest.MonkeyPatch,
    choice: MediaChoice | None,
) -> None:
    """Keep the original after encoding fails, with no published conversion."""
    sample_file_record.file_size = MAX_FILE_SIZE + 1
    add = AsyncMock(return_value=sample_file_record)
    monkeypatch.setattr(delivery.manager, "add_file_to_db", add)
    encode = AsyncMock(side_effect=FileTooLargeError(MAX_FILE_SIZE + 1, MAX_FILE_SIZE))
    monkeypatch.setattr(delivery.manager, "compress_file", encode)

    def confirm(_actor: int, *choices: MediaChoice) -> Decision:
        assert MediaChoice.KEEP in choices
        if choice is MediaChoice.COMPRESS and MediaChoice.COMPRESS not in choices:
            return Decision(choice=MediaChoice.KEEP)
        return Decision(choice=choice)

    await delivery.service.add_file_flow(
        delivery.harness.interaction,
        sample_file_record,
        view_factory=confirm,
    )
    if choice in (MediaChoice.KEEP, MediaChoice.COMPRESS):
        add.assert_awaited_once_with(sample_file_record)
        assert sample_file_record.conversion is None
    else:
        add.assert_not_awaited()
    assert encode.await_count == int(choice is MediaChoice.COMPRESS)


@pytest.mark.parametrize("outcome", ["success", "missing", "error"])
async def test_add_small_file(
    *,
    delivery: Delivery,
    sample_file_record: FileRecord,
    monkeypatch: pytest.MonkeyPatch,
    outcome: str,
) -> None:
    """Successful adds survive, rejected inserts and failures are reported."""
    add = AsyncMock(
        return_value=sample_file_record if outcome == "success" else None,
        side_effect=RuntimeError("insert failed") if outcome == "error" else None,
    )
    monkeypatch.setattr(delivery.manager, "add_file_to_db", add)

    def confirm(_actor: int, *_choices: MediaChoice) -> Decision:
        msg = "Small files must not prompt for compression"
        raise AssertionError(msg)

    if outcome == "error":
        with pytest.raises(RuntimeError, match="insert failed"):
            await delivery.service.add_file_flow(
                delivery.harness.interaction,
                sample_file_record,
                view_factory=confirm,
            )
    else:
        await delivery.service.add_file_flow(
            delivery.harness.interaction,
            sample_file_record,
            view_factory=confirm,
        )
    add.assert_awaited_once_with(sample_file_record)


@pytest.mark.parametrize(
    "scenario", [(True, True), (True, False), (False, True), (False, False)]
)
async def test_successful_compression_flow(
    *,
    delivery: Delivery,
    sample_file_record: FileRecord,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    scenario: tuple[bool, bool],
) -> None:
    """Compression preserves the original identity and converted metadata."""
    new_file, persists = scenario
    sample_file_record.file_size = MAX_FILE_SIZE + 1
    sample_file_record.file_path = tmp_path / "original.png"
    _ = sample_file_record.file_path.write_bytes(b"original")
    output = tmp_path / "small.png"
    _ = output.write_bytes(b"ok")
    converted = sample_file_record.model_copy(
        update={"file_path": output, "file_hash": "converted", "file_size": 2}
    )
    stored = sample_file_record.model_copy(
        update={
            "conversion": FileConversion(
                file_path=output, file_hash="converted", file_size=2
            ),
        }
    )
    monkeypatch.setattr(
        delivery.manager, "compress_file", AsyncMock(return_value=converted)
    )
    monkeypatch.setattr(
        delivery.manager,
        "add_file_to_db",
        AsyncMock(return_value=stored if persists else None),
    )
    monkeypatch.setattr(
        delivery.manager,
        "compress_file_into_db",
        AsyncMock(return_value=stored if persists else None),
    )

    def confirm(_actor: int, *_choices: MediaChoice) -> Decision:
        return Decision(choice=MediaChoice.COMPRESS)

    def options(_actor: int, *_choices: MediaChoice) -> Decision:
        return Decision(choice=MediaChoice.COMPRESS)

    if new_file:
        await delivery.service.add_file_flow(
            delivery.harness.interaction,
            sample_file_record,
            view_factory=confirm,
        )
        delivery.harness.channel_send.assert_not_awaited()
    else:
        monkeypatch.setattr(
            delivery.manager, "find_file", AsyncMock(return_value=sample_file_record)
        )
        await delivery.service.send_file_by_identifier(
            delivery.harness.interaction,
            "hash",
            "meme",
            view_factory=options,
        )
        if persists:
            delivery.harness.channel_send.assert_awaited_once()
        else:
            delivery.harness.channel_send.assert_not_awaited()
