"""Operational limits, native diagnostics and restorable SQLite backups."""

import shutil
import sqlite3
from contextlib import closing
from pathlib import Path
from unittest.mock import AsyncMock

import discord
import pytest

from core.exceptions import FileTooLargeError
from core.repositories import FileRepository
from core.services import file_manager as manager_module
from core.services.file_manager import FileManager
from tests.doubles import double
from tools import preflight
from tools.backup_database import backup_database
from tools.check_quality import quality_commands


def test_backup_includes_wal_and_can_be_restored(*, tmp_path: Path) -> None:
    """Backup reads committed WAL while the writer stays open and never overwrites."""
    source, destination = tmp_path / "source.db", tmp_path / "backup.db"
    with closing(sqlite3.connect(source)) as writer:
        _ = writer.execute("PRAGMA journal_mode = WAL")
        _ = writer.execute("CREATE TABLE example(value TEXT)")
        _ = writer.execute("INSERT INTO example VALUES ('keep')")
        writer.commit()
        assert source.with_suffix(".db-wal").exists()
        backup_database(source, destination)
        with pytest.raises(FileExistsError):
            backup_database(source, destination)
    restored = tmp_path / "restored.db"
    backup_database(destination, restored)
    with closing(sqlite3.connect(restored)) as connection:
        assert connection.execute("SELECT * FROM example").fetchall() == [("keep",)]
        assert connection.execute("PRAGMA integrity_check").fetchone() == ("ok",)


def test_backup_failure_preserves_source(*, tmp_path: Path) -> None:
    """A corrupt source does not leave an apparently successful empty backup."""
    source, destination = tmp_path / "source.db", tmp_path / "backup.db"
    _ = source.write_bytes(b"not SQLite")
    with pytest.raises(sqlite3.DatabaseError):
        backup_database(source, destination)
    assert not destination.exists()
    assert source.read_bytes() == b"not SQLite"


@pytest.mark.parametrize("available", [False, True])
def test_native_preflight_reports_missing_capabilities(
    *,
    monkeypatch: pytest.MonkeyPatch,
    available: bool,
) -> None:
    """A present binary without required encoders is still reported as incomplete."""

    def which(name: str) -> str | None:
        return name if available else None

    monkeypatch.setattr(shutil, "which", which)

    def output(command: list[str]) -> str:
        return "version 1" if command[-1].endswith("version") else ""

    monkeypatch.setattr(preflight, "tool_output", output)
    versions, issues = preflight.inspect_media_tools()
    assert "sqlite" in versions
    assert issues
    assert any(
        "encoder" in issue if available else "missing" in issue for issue in issues
    )


def test_quality_lanes_keep_benchmarks_explicit() -> None:
    """Static work cannot silently execute functional tests or load benchmarks."""
    assert not any("pytest" in command for command in quality_commands("static"))
    assert not any(command[-1] == "benchmark" for command in quality_commands())
    assert quality_commands("benchmark")[0][-1] == "benchmark"
    assert quality_commands("media")[0][-1] == "native_media"


@pytest.mark.parametrize("advertised", [False, True])
async def test_upload_input_limit(
    *,
    database: FileRepository,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    advertised: bool,
) -> None:
    """Reject large uploads before reading and check the received byte count."""
    monkeypatch.setattr(manager_module, "CATEGORY_MAP", {tmp_path: "meme"})
    monkeypatch.setattr(manager_module, "MAX_UPLOAD_SIZE", 2)
    read = AsyncMock(return_value=b"large")
    attachment = double(
        discord.Attachment, filename="a.png", size=5 if advertised else 0, read=read
    )
    with pytest.raises(FileTooLargeError):
        _ = await FileManager(database).download_file(attachment, "meme")
    if advertised:
        read.assert_not_awaited()
    else:
        read.assert_awaited_once()
