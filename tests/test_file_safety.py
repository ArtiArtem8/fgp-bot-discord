"""Regression tests for file ownership and bounded file operations."""

import asyncio
import hashlib
from pathlib import Path

import pytest

from core.api_compressor import ApiCompressor
from utils.async_file_utils import hash_file
from utils.media.video import allocate_bitrates


@pytest.mark.parametrize("chunk_size", [0, -1])
async def test_hash_rejects_unbounded_or_empty_chunks(
    *,
    tmp_path: Path,
    chunk_size: int,
) -> None:
    """Invalid chunk sizes must not silently hash an empty stream."""
    source = tmp_path / "source"
    _ = source.write_bytes(b"payload")
    with pytest.raises(ValueError, match="chunk_size"):
        _ = await hash_file(source, chunk_size)


async def test_hash_reads_all_chunks(*, tmp_path: Path) -> None:
    """The digest covers the final partial chunk as well."""
    source = tmp_path / "source"
    payload = b"payload"
    _ = source.write_bytes(payload)
    assert await hash_file(source, 2) == hashlib.sha256(payload).hexdigest()


@pytest.mark.parametrize("duration", [0.0, -1.0, float("nan"), float("inf")])
def test_bitrates_reject_invalid_duration(*, duration: float) -> None:
    """Duration must be finite and positive before computing bitrates."""
    with pytest.raises(ValueError, match="duration"):
        _ = allocate_bitrates(1024, duration)


async def test_compression_cleans_both_owned_files(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Successful compression removes source and result, preserving other files."""
    unrelated = tmp_path / "keep.txt"
    _ = unrelated.write_bytes(b"keep")

    async def compress(
        source: Path, target_size: int, *, output_dir: Path | None = None
    ) -> Path:
        assert output_dir is None
        assert await asyncio.to_thread(source.read_bytes) == b"large"
        assert target_size == 2
        result = source.with_stem(source.stem + "_compressed")
        _ = result.write_bytes(b"ok")
        return result

    monkeypatch.setattr("utils.media.compression.compress_image", compress)
    compressor = ApiCompressor(tmp_path)
    async with compressor.staged_source(b"large", ".png") as source:
        result = await compressor.prepare_file(source, target_size=2)
    assert result.data == b"ok"
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == [unrelated]
