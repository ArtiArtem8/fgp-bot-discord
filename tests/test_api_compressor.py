"""API preparation owns candidate files and returns bytes only when they fit."""

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

import core.api_compressor as compressor_module
from core.api_compressor import ApiCompressor, CompressorConfig
from utils import compress_utils as encoding
from utils.compress_utils import VideoEncoding
from utils.media.errors import PreparationError, PreparationFailure


async def test_small_original_bypasses_encoding(*, tmp_path: Path) -> None:
    """Preserve the original bytes and use a format-based public name."""
    compressor = ApiCompressor(CompressorConfig(tmp_path, max_file_size=16))
    result = await compressor.compress_if_needed(b"small-file", "source.webp")
    assert result.data == b"small-file"
    assert result.filename == "image.webp"
    assert not result.was_compressed
    assert result.original_size == result.final_size == 10
    assert result.target_size == 16
    assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))


@pytest.mark.parametrize("fits", [True, False])
async def test_candidate_is_measured_before_reading(
    *, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fits: bool
) -> None:
    """Oversize is an outcome, unread into memory, with all owned paths removed."""
    compressor = ApiCompressor(CompressorConfig(tmp_path, max_file_size=4))
    candidate = tmp_path / "candidate.png"
    data = b"ok" if fits else b"too-big"
    _ = candidate.write_bytes(data)
    encode = AsyncMock(return_value=candidate)
    read = Mock(return_value=data)
    monkeypatch.setattr(compressor_module, "encode_delivery_candidate", encode)
    monkeypatch.setattr(compressor, "_read", read)
    result = await compressor.compress_if_needed(b"toolarge", "image.png")
    assert result.data == (data if fits else None)
    assert result.original_size == 8
    assert result.final_size == len(data)
    assert result.target_size == 4
    assert result.filename == "image.png"
    assert result.was_compressed
    assert read.call_count == int(fits)
    assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))


async def test_failed_encode_cleans_staged_source(
    *, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Propagate a typed error and remove the input staged by the compressor."""
    compressor = ApiCompressor(CompressorConfig(tmp_path, max_file_size=4))
    monkeypatch.setattr(
        compressor_module,
        "encode_delivery_candidate",
        AsyncMock(side_effect=PreparationError(PreparationFailure.ENCODER_UNAVAILABLE)),
    )
    with pytest.raises(PreparationError, match="encoder_unavailable"):
        _ = await compressor.compress_if_needed(b"toolarge", "image.png")
    assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))


@pytest.mark.parametrize(
    ("filename", "output_suffix", "container"),
    [
        ("image.webp", ".webp", None),
        ("video.webm", ".webm", "webm"),
        ("video.mov", ".mp4", "mp4"),
    ],
)
async def test_preparation_selects_delivery_container(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    filename: str,
    output_suffix: str,
    container: str | None,
) -> None:
    """Use the encoder's actual suffix and retain the existing WebM policy."""
    candidate = tmp_path / f"encoded{output_suffix}"
    _ = candidate.write_bytes(b"encoded")
    compress = AsyncMock(return_value=candidate)
    monkeypatch.setattr(
        encoding, "compress_image" if container is None else "compress_video", compress
    )
    compressor = ApiCompressor(CompressorConfig(tmp_path, max_file_size=16))
    result = await compressor.compress_if_needed(b"source" * 3, filename)
    compress.assert_awaited_once()
    assert compress.call_args is not None
    if container is not None:
        assert compress.call_args.kwargs["encoding"] == VideoEncoding(
            container=container
        )
    assert result.filename.endswith(output_suffix)


async def test_unsupported_large_source_has_typed_failure(*, tmp_path: Path) -> None:
    """A format the encoder cannot process does not become a successful conversion."""
    compressor = ApiCompressor(CompressorConfig(tmp_path, max_file_size=4))
    with pytest.raises(PreparationError) as error:
        _ = await compressor.compress_if_needed(b"toolarge", "notes.txt")
    assert error.value.reason is PreparationFailure.UNSUPPORTED_FORMAT
    assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))
