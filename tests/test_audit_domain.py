"""Domain validation and migration rollback using actual SQLite storage."""

import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import aiosqlite
import pytest
from pydantic import ValidationError

from core.db import Database
from core.models import FileConversion, FileRecord, GuildUsage
from core.models.media_content import parse_posts
from core.repositories import FileRepository

MIGRATIONS = Path(__file__).parents[1] / "core" / "db" / "migrations"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("file_size", True),
        ("file_size", -1),
        ("file_size", "10"),
        ("file_size", 2**63),
        ("category", "unknown"),
        ("file_hash", ""),
        ("file_hash", "../unsafe"),
        ("created_at", "yesterday"),
        ("conversion", {"file_path": Path("partial.png")}),
    ],
)
def test_file_model_rejects_invalid_values(
    *,
    sample_file_record: FileRecord,
    field: str,
    value: object,
) -> None:
    """Invalid construction and assignment fail without corrupting existing state."""
    data = sample_file_record.model_dump()
    data[field] = value
    with pytest.raises(ValidationError):
        _ = FileRecord.model_validate(data)
    before = sample_file_record.model_dump()
    with pytest.raises(ValidationError):
        setattr(sample_file_record, field, value)
    assert sample_file_record.model_dump() == before


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("file_size", 2),
        ("file_hash", "b" * 64),
        ("file_path", Path("changed")),
    ],
)
def test_conversion_is_complete_and_immutable(*, field: str, value: object) -> None:
    """Conversion fields cannot be published or mutated independently."""
    conversion = FileConversion(
        file_path=Path("valid"), file_hash="a" * 64, file_size=1
    )
    with pytest.raises(ValidationError):
        setattr(conversion, field, value)
    with pytest.raises(ValidationError):
        _ = GuildUsage.model_validate({"send_count": True})
    with pytest.raises(ValidationError):
        _ = GuildUsage(send_count=-1)


@pytest.mark.parametrize("size", [True, -1, "12"])
def test_remote_size_is_not_coerced(*, size: object) -> None:
    """The external API parser cannot silently accept invalid scalar types."""
    with pytest.raises(ValidationError):
        _ = parse_posts(
            [
                {
                    "id": 1,
                    "rating": "s",
                    "files": {
                        "meta": {"md5": "a" * 32, "size": size, "ext": "png"},
                        "original": {"url": "https://example.invalid/a.png"},
                    },
                }
            ]
        )


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE file_tracking SET file_size = -1",
        "UPDATE file_tracking SET converted_path = 'partial'",
        (
            "UPDATE file_tracking SET converted_size = -1, "
            "converted_path = 'x', converted_hash = 'x'"
        ),
        "UPDATE file_tracking SET category = 'unknown'",
        "UPDATE file_tracking SET file_size = 1.5",
        "UPDATE file_tracking SET file_hash = ''",
        "UPDATE guild_file_usage SET send_count = -1",
    ],
)
async def test_sql_constraints_reject_invalid_updates(
    *,
    database: FileRepository,
    sample_file_record: FileRecord,
    sql: str,
) -> None:
    """Even writes bypassing the repository must preserve domain invariants."""
    await database.insert_file_record(sample_file_record)
    _ = await database.increment_send_count(sample_file_record.file_hash, "guild")
    with pytest.raises(aiosqlite.IntegrityError):
        async with database.database.transaction_write("invalid") as connection:
            _ = await connection.execute(sql)


@pytest.mark.parametrize("invalid", [False, True])
async def test_constraint_migration_preserves_or_rolls_back(
    *,
    tmp_path: Path,
    invalid: bool,
) -> None:
    """Valid legacy rows survive; invalid legacy rows abort without losing data."""
    path = tmp_path / "legacy.db"
    with sqlite3.connect(path) as connection:
        _ = connection.executescript(
            (MIGRATIONS / "0001_init.sql").read_text(encoding="utf-8")
        )
        _ = connection.executescript(
            (MIGRATIONS / "0002_guild_usage.sql").read_text(encoding="utf-8")
        )
        _ = connection.execute("PRAGMA user_version = 2")
        _ = connection.execute(
            """INSERT INTO file_tracking
            (file_hash, file_path, file_size, category, created_at)
            VALUES (?, 'source.png', ?, 'meme', ?)""",
            ("a" * 64, -1 if invalid else 123, datetime.now(UTC).isoformat()),
        )
        _ = connection.execute(
            "INSERT INTO guild_file_usage VALUES (?, 'guild', 7, NULL)", ("a" * 64,)
        )
    connection.close()
    migrations = tmp_path / "migrations"
    migrations.mkdir()
    for name in ("0001_init.sql", "0002_guild_usage.sql", "0004_file_invariants.sql"):
        _ = (migrations / name).write_text(
            (MIGRATIONS / name).read_text(encoding="utf-8"), encoding="utf-8"
        )
    database = Database(path, migrations_dir=migrations)
    try:
        if invalid:
            with pytest.raises(aiosqlite.IntegrityError):
                await database.connect()
        else:
            await database.connect()
    finally:
        await database.close()
    with sqlite3.connect(path) as connection:
        assert connection.execute("PRAGMA user_version").fetchone() == (
            2 if invalid else 4,
        )
        assert connection.execute("SELECT file_size FROM file_tracking").fetchone() == (
            -1 if invalid else 123,
        )
        assert connection.execute(
            "SELECT send_count FROM guild_file_usage"
        ).fetchone() == (7,)
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
        assert connection.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    connection.close()


async def test_newer_schema_is_rejected(*, tmp_path: Path) -> None:
    """A downgrade fails before application code can use an unknown schema."""
    path = tmp_path / "future.db"
    with sqlite3.connect(path) as connection:
        _ = connection.execute("PRAGMA user_version = 999")
        _ = connection.execute("CREATE TABLE future(value TEXT)")
        _ = connection.execute("INSERT INTO future VALUES ('keep')")
    connection.close()
    database = Database(path)
    with pytest.raises(RuntimeError, match="newer than supported"):
        await database.connect()
    with sqlite3.connect(path) as connection:
        assert connection.execute("PRAGMA user_version").fetchone() == (999,)
        assert connection.execute("SELECT * FROM future").fetchall() == [("keep",)]
    connection.close()
