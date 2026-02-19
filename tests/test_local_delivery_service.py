"""Tests for local delivery service helper behavior and formatting."""

from datetime import UTC, datetime
import logging
from pathlib import Path

from core.models import FileRecord
from core.services.delivery_service import LocalDeliveryService


def _dummy_emoji_provider(guild: object | None) -> str:  # noqa: ARG001
    """Return deterministic emoji for tests."""
    return "🙂"


def _build_service() -> LocalDeliveryService:
    """Create service with minimal test doubles for static/helper methods."""
    bot = object()
    return LocalDeliveryService(
        bot=bot,  # type: ignore[arg-type]
        logger=logging.getLogger("tests.local_delivery_service"),
        emoji_provider=_dummy_emoji_provider,
    )


def _record(
    *,
    file_hash: str = "h1",
    file_size: int = 1024,
    converted_size: int | None = None,
    converted_hash: str | None = None,
    converted_path: Path | None = None,
) -> FileRecord:
    """Create FileRecord fixture helper."""
    return FileRecord(
        file_path=Path("data/meme/a.png"),
        file_hash=file_hash,
        file_size=file_size,
        converted_size=converted_size,
        converted_hash=converted_hash,
        converted_path=converted_path,
        category="meme",
        created_at=datetime.now(UTC),
    )


class TestLocalDeliveryServiceHelpers:
    """Pure helper tests that require no Discord runtime."""

    def test_human_readable_size(self) -> None:
        service = _build_service()
        assert service.human_readable_size(1024) == "1.00 KB"

    def test_is_compressible_path(self) -> None:
        assert LocalDeliveryService.is_compressible_path(Path("x.mp4")) is True
        assert LocalDeliveryService.is_compressible_path(Path("x.txt")) is False

    def test_build_delivery_filename_prefers_converted_hash(self) -> None:
        rec = _record(
            file_hash="orig",
            converted_hash="conv",
            converted_size=100,
            converted_path=Path("data/converted/conv.webp"),
        )
        filename = LocalDeliveryService.build_delivery_filename(
            rec,
            Path("data/converted/conv.webp"),
        )
        assert filename == "conv.webp"

    def test_build_delivery_filename_uses_original_hash_for_original_path(self) -> None:
        rec = _record(file_hash="orig")
        filename = LocalDeliveryService.build_delivery_filename(rec, rec.file_path)
        assert filename == "orig.png"

    def test_format_record_display_includes_converted_section(self) -> None:
        service = _build_service()
        rec = _record(
            file_hash="orig",
            converted_hash="conv",
            converted_size=512,
            converted_path=Path("data/converted/conv.webp"),
        )
        output = service.format_record_display(rec)
        assert "Compressed size" in output
        assert "Compressed hash" in output

