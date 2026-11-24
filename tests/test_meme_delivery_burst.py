"""Concurrent meme delivery uses persistent guild history across channels."""

import asyncio
import hashlib
from collections.abc import Callable, Coroutine
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import discord
import pytest

from cogs.local_cog import LocalCog
from core.models import FileRecord
from core.repositories import FileRepository
from core.services.file_manager import FileManager
from main import FGPBot
from tests.doubles import InteractionHarness, double
from tests.test_cogs import invoke


def burst_interaction(
    guild_id: int,
    channel_id: int,
    uploads: dict[int, list[str]],
    started: asyncio.Event,
    release: asyncio.Event,
) -> InteractionHarness:
    """Capture uploaded bytes while holding the first upload in each guild."""

    async def upload(*, file: discord.File, **_kwargs: object) -> None:
        uploads[guild_id].append(hashlib.sha256(file.fp.read()).hexdigest())
        if all(uploads.values()):
            started.set()
        _ = await release.wait()

    harness = InteractionHarness()
    harness.channel_send.side_effect = upload
    harness.interaction.guild_id = guild_id
    harness.interaction.channel = double(
        discord.TextChannel, id=channel_id, send=harness.channel_send, nsfw=True
    )
    message = double(discord.WebhookMessage, guild=None, edit=AsyncMock())
    harness.edit_original.return_value = message
    return harness


async def run_burst(
    request: Callable[[], Coroutine[object, object, None]],
    started: asyncio.Event,
    release: asyncio.Event,
) -> None:
    """Overlap 200 requests before releasing the two first pending uploads."""
    async with asyncio.timeout(20), asyncio.TaskGroup() as tasks:
        for _ in range(200):
            _ = tasks.create_task(request())
        _ = await started.wait()
        release.set()


@pytest.mark.parametrize("file_count", [1, 24])
async def test_meme_burst_preserves_guild_uniqueness_after_restart(
    *, database: FileRepository, tmp_path: Path, file_count: int
) -> None:
    """Real selection/SQLite suppress repeats across channels and a restart."""
    expected = await seed_memes(database, tmp_path, file_count)
    uploads: dict[int, list[str]] = {701: [], 702: []}
    started, release = asyncio.Event(), asyncio.Event()
    interactions = [
        burst_interaction(guild, channel, uploads, started, release).interaction
        for guild in uploads
        for channel in (guild * 10, guild * 10 + 1)
    ]
    cog = LocalCog(double(FGPBot, file_manager=FileManager(database), emojis=[]))
    requests = iter(interactions * 50)

    async def request() -> None:
        await invoke(LocalCog.meme, cog, next(requests))

    await run_burst(request, started, release)
    for guild, hashes in uploads.items():
        assert len(hashes) == file_count
        assert set(hashes) == expected
        assert await database.get_unsent_files(str(guild), "meme") == []
    async with database.database.conn.execute(
        "SELECT send_count FROM guild_file_usage"
    ) as cursor:
        assert [tuple(row) for row in await cursor.fetchall()] == [(1,)] * (
            file_count * 2
        )

    await database.database.close()
    await database.database.connect()
    cog = LocalCog(double(FGPBot, file_manager=FileManager(database), emojis=[]))
    requests = iter(interactions * 50)
    await run_burst(request, started, release)
    assert all(len(hashes) == file_count for hashes in uploads.values())


async def seed_memes(database: FileRepository, directory: Path, count: int) -> set[str]:
    """Store distinct real bytes with their actual content identities."""
    hashes: set[str] = set()
    for index in range(count):
        payload = f"distinct meme {index}".encode()
        path = directory / f"meme-{index}.png"
        _ = await asyncio.to_thread(path.write_bytes, payload)
        digest = hashlib.sha256(payload).hexdigest()
        hashes.add(digest)
        await database.insert_file_record(
            FileRecord(
                file_path=path,
                file_hash=digest,
                file_size=len(payload),
                category="meme",
                created_at=datetime(2026, 1, 1, tzinfo=UTC),
            )
        )
    return hashes


async def test_concurrent_usage_writes_keep_counts_separate(
    *, database: FileRepository, sample_file_record: FileRecord
) -> None:
    """Concurrent UPSERTs lose no increments and never overwrite another guild."""
    await database.insert_file_record(sample_file_record)
    async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
        for guild in ("701", "702"):
            for _ in range(50):
                _ = tasks.create_task(
                    database.increment_send_count(sample_file_record.file_hash, guild)
                )
    async with database.database.conn.execute(
        "SELECT guild_id, send_count FROM guild_file_usage ORDER BY guild_id"
    ) as cursor:
        assert [tuple(row) for row in await cursor.fetchall()] == [
            ("701", 50),
            ("702", 50),
        ]
