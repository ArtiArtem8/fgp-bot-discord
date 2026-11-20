"""Shared storage keeps Windows paths while Linux uses mounted files."""

from datetime import UTC, datetime
from json import dumps
from pathlib import Path

import pytest
from PIL import Image

from config import parse_windows_drives
from core.models import FileRecord
from core.repositories import FileRepository
from core.repositories.media_paths import MediaPaths
from utils.compress_utils import compress_image


def test_native_paths_are_unchanged() -> None:
    """No configured mapping preserves existing Windows and Linux behavior."""
    paths = MediaPaths()
    native = Path("data/memes/file.png")
    assert paths.decode(str(native)) == native
    assert paths.encode(native) == str(native)
    assert paths.query("file_path = ?") == "file_path = ?"


def test_shared_paths_round_trip(tmp_path: Path) -> None:
    """Legacy drive case and Unicode survive conversion without a DB migration."""
    paths = MediaPaths((("E:", tmp_path),))
    local = tmp_path / "Python/fgpbot/all/пример.png"
    assert paths.decode(r"e:\Python\fgpbot\all\пример.png") == local
    assert paths.encode(local) == r"E:\Python\fgpbot\all\пример.png"
    with pytest.raises(ValueError, match="traversal"):
        _ = paths.decode(r"E:\..\elsewhere.png")
    with pytest.raises(ValueError, match="outside"):
        _ = paths.encode(tmp_path.parent / "outside.png")


@pytest.mark.parametrize("value", ["[]", '{"EE:": "/mnt/HDD"}', '{"E:": "relative"}'])
def test_invalid_mount_configuration(value: str) -> None:
    """Reject invalid mount configuration before opening the bot database."""
    with pytest.raises(ValueError, match=r"validation error|Invalid"):
        _ = parse_windows_drives(value)


def test_mount_configuration(tmp_path: Path) -> None:
    """Normalize drive letters without changing the configured mount root."""
    assert parse_windows_drives(dumps({"e:": str(tmp_path)})) == (("E:", tmp_path),)


async def test_repository_reads_and_writes_windows_paths(
    database: FileRepository, tmp_path: Path
) -> None:
    """Lookup, conversion and deletion work against mixed-case legacy records."""
    repository = FileRepository(
        database.database, paths=MediaPaths((("E:", tmp_path),))
    )
    original = tmp_path / "data/memes/file.png"
    converted = tmp_path / "data/converted/file.png"
    record = FileRecord(
        file_path=original,
        file_hash="shared",
        file_size=100,
        created_at=datetime.now(UTC),
    )
    await repository.insert_file_record(record)
    async with database.database.transaction_write("legacy_case") as connection:
        _ = await connection.execute(
            "UPDATE file_tracking SET file_path = ? WHERE file_hash = ?",
            (r"e:\data\memes\file.png", "shared"),
        )
    loaded = await repository.get_file_record_by_path(original)
    assert loaded is not None
    assert loaded.file_path == original
    assert await repository.get_all_filepaths_of_category("meme") == (original,)
    assert await repository.is_path_referenced(original)
    updated = await repository.update_converted_file(
        "shared", converted, "converted", 50
    )
    assert updated is not None
    assert updated.converted_path == converted
    async with database.database.read_cursor() as cursor:
        _ = await cursor.execute("SELECT converted_path FROM file_tracking")
        row = await cursor.fetchone()
    assert row is not None
    assert row[0] == r"E:\data\converted\file.png"
    assert await repository.delete_file_record_by_path(original)


async def test_compression_uses_separate_output_directory(tmp_path: Path) -> None:
    """Compress a real image without requiring writes beside the original."""
    source_dir = tmp_path / "readonly"
    source_dir.mkdir()
    source = source_dir / "original.png"
    with Image.new("RGB", (32, 32), "red") as picture:
        picture.save(source)
    before = source.read_bytes()
    output_dir = tmp_path / "temp"
    output_dir.mkdir()
    source_dir.chmod(0o555)
    try:
        output = await compress_image(source, 10_000, output_dir=output_dir)
        assert output.parent == output_dir
        assert output.is_file()
        assert source.read_bytes() == before
        assert list(source_dir.iterdir()) == [source]
    finally:
        source_dir.chmod(0o755)
