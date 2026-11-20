"""Tests for [`ApiCompressor`](core/api_compressor.py)."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock, call

import pytest

import core.api_compressor as api_compressor_module
from core.api_compressor import ApiCompressor, CompressorConfig
from core.exceptions import FileTooLargeError
from utils.compress_utils import VideoEncoding


class TestApiCompressorPublicBehavior:
    """Verify public compression workflow behavior."""

    @pytest.mark.asyncio
    async def test_compress_if_needed_returns_original_when_file_is_small(
        self,
        *,
        tmp_path: Path,
    ) -> None:
        """Small files should bypass compression and preserve original metadata."""
        compressor = ApiCompressor(
            CompressorConfig(temp_dir=tmp_path, max_file_size=16),
        )
        data = b"small-file"

        result = await compressor.compress_if_needed(data, "image.png")

        assert result.data == data
        assert result.filename == "image.png"
        assert result.was_compressed is False
        assert result.original_size == len(data)
        assert result.final_size == len(data)

    @pytest.mark.asyncio
    async def test_compress_if_needed_returns_compressed_result_for_large_file(
        self,
        *,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
    ) -> None:
        """Large files should use the compression pipeline and cleanup temp files."""
        compressor = ApiCompressor(
            CompressorConfig(temp_dir=tmp_path, max_file_size=4),
        )
        temp_path = tmp_path / "source.png"
        compressed_path = tmp_path / "source_compressed.png"
        compressed_data = b"ok"

        write_temp_file = AsyncMock(return_value=temp_path)
        compress_file = AsyncMock(return_value=compressed_path)
        read_file = AsyncMock(return_value=compressed_data)
        cleanup_file = AsyncMock()

        monkeypatch.setattr(compressor, "_write_temp_file", write_temp_file)
        monkeypatch.setattr(compressor, "_compress_file", compress_file)
        monkeypatch.setattr(compressor, "_read_file", read_file)
        monkeypatch.setattr(compressor, "_cleanup_file", cleanup_file)

        result = await compressor.compress_if_needed(b"toolarge", "image.png")

        write_temp_file.assert_awaited_once_with(b"toolarge", "image.png")
        compress_file.assert_awaited_once_with(temp_path)
        read_file.assert_awaited_once_with(compressed_path)
        assert cleanup_file.await_args_list[-1] == call(temp_path)
        assert result.data == compressed_data
        assert result.filename == compressed_path.name
        assert result.was_compressed is True
        assert result.original_size == len(b"toolarge")
        assert result.final_size == len(compressed_data)

    @pytest.mark.asyncio
    async def test_compress_if_needed_raises_when_compressed_file_stays_too_large(
        self,
        *,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
    ) -> None:
        """Oversized compressed results should raise compression-size errors."""
        compressor = ApiCompressor(
            CompressorConfig(temp_dir=tmp_path, max_file_size=3),
        )
        temp_path = tmp_path / "source.png"
        compressed_path = tmp_path / "source_compressed.png"
        cleanup_file = AsyncMock()

        monkeypatch.setattr(
            compressor,
            "_write_temp_file",
            AsyncMock(return_value=temp_path),
        )
        monkeypatch.setattr(
            compressor,
            "_compress_file",
            AsyncMock(return_value=compressed_path),
        )
        monkeypatch.setattr(
            compressor,
            "_read_file",
            AsyncMock(return_value=b"still-too-big"),
        )
        monkeypatch.setattr(compressor, "_cleanup_file", cleanup_file)

        with pytest.raises(FileTooLargeError):
            _ = await compressor.compress_if_needed(b"toolarge", "image.png")

        assert cleanup_file.await_args_list[-1] == call(temp_path)

    @pytest.mark.asyncio
    async def test_compress_if_needed_cleans_temp_file_when_compression_fails(
        self,
        *,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
    ) -> None:
        """Temporary files should be cleaned even when compression raises."""
        compressor = ApiCompressor(
            CompressorConfig(temp_dir=tmp_path, max_file_size=4),
        )
        temp_path = tmp_path / "source.png"
        cleanup_file = AsyncMock()

        monkeypatch.setattr(
            compressor,
            "_write_temp_file",
            AsyncMock(return_value=temp_path),
        )
        monkeypatch.setattr(
            compressor,
            "_compress_file",
            AsyncMock(side_effect=RuntimeError("compression failed")),
        )
        monkeypatch.setattr(compressor, "_cleanup_file", cleanup_file)

        with pytest.raises(RuntimeError, match="compression failed"):
            _ = await compressor.compress_if_needed(b"toolarge", "image.png")

        assert cleanup_file.await_args_list[-1] == call(temp_path)


class TestApiCompressorRouting:
    """Verify internal file-type routing for compression."""

    @pytest.mark.parametrize(
        ("filename", "compressor_name", "expected_container"),
        [
            pytest.param("image.png", "compress_image", None, id="image"),
            pytest.param("video.webm", "compress_video", "webm", id="video"),
        ],
    )
    @pytest.mark.asyncio
    async def test_compress_file_routes_supported_suffix(
        self,
        *,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        filename: str,
        compressor_name: str,
        expected_container: str | None,
    ) -> None:
        """Supported files should reach the matching compression utility."""
        compressor = ApiCompressor(
            CompressorConfig(temp_dir=tmp_path, max_file_size=1024),
        )
        compressed_path = tmp_path / f"compressed{Path(filename).suffix}"
        _ = compressed_path.write_bytes(b"ok")
        compress = AsyncMock(return_value=compressed_path)

        monkeypatch.setattr(api_compressor_module, compressor_name, compress)

        result = await compressor.compress_if_needed(b"x" * 1025, filename)

        compress.assert_awaited_once()
        assert compress.call_args is not None
        assert compress.call_args.args[1:] == (1024,)
        if expected_container is not None:
            assert compress.call_args.kwargs == {
                "encoding": VideoEncoding(container=expected_container)
            }
        assert result.filename == compressed_path.name

    @pytest.mark.asyncio
    async def test_compress_file_rejects_unsupported_suffix(
        self,
        *,
        tmp_path: Path,
    ) -> None:
        """Unsupported file types should raise a clear `ValueError`."""
        compressor = ApiCompressor(
            CompressorConfig(temp_dir=tmp_path, max_file_size=2048),
        )

        with pytest.raises(ValueError, match=r"Unsupported file type: \.txt"):
            _ = await compressor.compress_if_needed(b"x" * 2049, "notes.txt")
