"""Tests for local delivery service helper behavior and formatting."""

import logging
from collections.abc import Callable
from pathlib import Path

import pytest

from core.models import FileRecord
from core.services.delivery_service import LocalDeliveryService
from core.services.file_manager import FileManager
from tests.doubles import double


def _dummy_emoji_provider(_guild: object | None) -> str:
    """Return deterministic emoji for tests."""
    return "🙂"


@pytest.fixture(name="local_delivery_service")
def local_delivery_service_fixture() -> LocalDeliveryService:
    """Create a service with minimal test doubles for helper tests."""
    manager = double(FileManager)
    return LocalDeliveryService(
        get_file_manager=lambda: manager,
        logger=logging.getLogger("tests.local_delivery_service"),
        emoji_provider=_dummy_emoji_provider,
    )


class TestLocalDeliveryServiceHelpers:
    """Pure helper tests that require no Discord runtime."""

    def test_human_readable_size(
        self,
        *,
        local_delivery_service: LocalDeliveryService,
    ) -> None:
        """Human-readable sizes should use binary units."""
        assert local_delivery_service.human_readable_size(1024) == "1.00 KB"

    def test_is_compressible_path(self) -> None:
        """Compressible suffix detection should match supported media types."""
        assert LocalDeliveryService.is_compressible_path(Path("x.mp4")) is True
        assert LocalDeliveryService.is_compressible_path(Path("x.txt")) is False

    @pytest.mark.parametrize(
        ("converted_path", "converted_hash", "expected_filename"),
        [
            pytest.param(None, None, "orig.png", id="original"),
            pytest.param(
                Path("data/converted/conv.webp"),
                "conv",
                "conv.webp",
                id="converted",
            ),
        ],
    )
    def test_build_delivery_filename(
        self,
        *,
        file_record_factory: Callable[..., FileRecord],
        converted_path: Path | None,
        converted_hash: str | None,
        expected_filename: str,
    ) -> None:
        """Use the hash and extension of the selected file representation."""
        record = file_record_factory(
            file_hash="orig",
            converted_path=converted_path,
            converted_hash=converted_hash,
            converted_size=100 if converted_path else None,
        )
        filename = LocalDeliveryService.build_delivery_filename(
            record,
            converted_path or record.file_path,
        )
        assert filename == expected_filename

    @pytest.mark.parametrize("converted_size", [0, 512])
    def test_format_record_display_includes_converted_section(
        self,
        *,
        local_delivery_service: LocalDeliveryService,
        file_record_factory: Callable[..., FileRecord],
        converted_size: int,
    ) -> None:
        """Formatted output should include converted-file details when present."""
        record = file_record_factory(
            file_hash="orig",
            converted_hash="conv",
            converted_size=converted_size,
            converted_path=Path("data/converted/conv.webp"),
            category="meme",
        )
        output = local_delivery_service.format_record_display(record)
        assert "Compressed size" in output
        assert "Compressed hash" in output
