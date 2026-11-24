"""Startup configuration, import safety and cleanup without external services."""

import asyncio
import logging
import logging.config
import subprocess
import sys
from collections.abc import Coroutine
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import discord
import pytest

import config
import main
from core.api_client import APIConfig, MediaAPIClient
from core.discord_interaction_utils import report_command_error
from core.exceptions import BotNotInitializedError
from core.repositories.media_paths import MediaPaths
from main import FGPBot
from tests.doubles import InteractionHarness, double


def test_only_required_gateway_intents_are_requested() -> None:
    """Slash commands, message listeners and emoji caches retain their event inputs."""
    assert main.intents.guilds
    assert main.intents.guild_messages
    assert main.intents.dm_messages
    assert main.intents.message_content
    assert main.intents.emojis_and_stickers
    assert not main.intents.members
    assert not main.intents.presences
    assert not main.intents.voice_states


@pytest.mark.parametrize("acknowledged", [True, False])
async def test_command_errors_resolve_pending_interactions(
    *, acknowledged: bool
) -> None:
    """The installed tree handler gives safe feedback before and after deferral."""
    harness = InteractionHarness()
    harness.done.return_value = acknowledged
    bot = FGPBot()
    assert bot.tree.on_error is report_command_error
    try:
        await report_command_error(
            harness.interaction, discord.app_commands.CheckFailure("secret detail")
        )
        response = harness.edit_original if acknowledged else harness.respond
        response.assert_awaited_once()
        assert response.call_args is not None
        assert "secret detail" not in str(response.call_args)
        if not acknowledged:
            assert response.call_args.kwargs["ephemeral"] is True
    finally:
        await bot.close()


async def test_expired_error_response_does_not_escape() -> None:
    """An expired token during error reporting is logged without a second failure."""
    harness = InteractionHarness()
    harness.respond.side_effect = discord.NotFound(
        double(aiohttp.ClientResponse, status=404, reason="gone"), "gone"
    )
    bot = FGPBot()
    assert bot.tree.on_error is report_command_error
    try:
        await report_command_error(
            harness.interaction, discord.app_commands.AppCommandError("failed")
        )
        harness.channel_send.assert_not_awaited()
    finally:
        await bot.close()


async def test_error_on_public_defer_does_not_edit_or_send_followup(
    *, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A legacy first followup may inherit visibility from a public defer."""
    harness = InteractionHarness()
    harness.done.return_value = True
    message = double(discord.InteractionMessage, flags=discord.MessageFlags())
    monkeypatch.setattr(
        harness.interaction, "original_response", AsyncMock(return_value=message)
    )
    await report_command_error(
        harness.interaction, discord.app_commands.AppCommandError("synthetic_secret")
    )
    harness.edit_original.assert_not_awaited()
    harness.followup.assert_not_awaited()
    harness.channel_send.assert_not_awaited()


def test_import_does_not_create_resources() -> None:
    """A fresh process can import main while startup side effects are forbidden."""
    source = """
from unittest.mock import patch
with (
    patch('pathlib.Path.mkdir', side_effect=AssertionError('mkdir')),
    patch('logging.config.dictConfig', side_effect=AssertionError('logging')),
    patch('dotenv.load_dotenv', side_effect=AssertionError('dotenv')),
):
    import main
"""
    # The code and executable are fixed by this test, with no user input.
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", source],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("DISCORD_BOT_TOKEN", ""),
        ("DISCORD_BOT_OWNER_ID", "-1"),
        ("DISCORD_BOT_OWNER_ID", "invalid"),
        ("LOG_LEVEL", "unknown"),
    ],
)
def test_invalid_configuration(
    *, monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    """Reject invalid settings before starting Discord or configuring logging."""
    monkeypatch.setenv("DISCORD_BOT_TOKEN", "test-token")
    monkeypatch.setenv("DISCORD_BOT_OWNER_ID", "123")
    monkeypatch.setenv(name, value)
    with pytest.raises(ValueError, match=r"TOKEN|owner ID|LOG_LEVEL|invalid literal"):
        _ = config.load_settings()


def test_configuration_and_directories(
    *, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Explicit preparation uses only the selected data paths."""
    for name in ("DATA_DIR", "MEME_DIR", "PRIVATE_DIR", "CONVERTED_DIR", "TEMP_DIR"):
        monkeypatch.setattr(config, name, tmp_path / name)
    monkeypatch.setenv("DISCORD_BOT_TOKEN", "test-token")
    monkeypatch.setenv("DISCORD_BOT_OWNER_ID", "123")
    monkeypatch.setenv("LOG_LEVEL", "INFO")
    settings = config.load_settings()
    assert settings.owner_id == 123
    config.prepare_directories()
    assert len(list(tmp_path.iterdir())) == 5
    assert config.logging_config(settings)["version"] == 1


async def test_uninitialized_bot_properties_and_close() -> None:
    """Resource access fails clearly before setup; repeated close remains safe."""
    bot = FGPBot()
    for access in (
        lambda: bot.db,
        lambda: bot.file_repo,
        lambda: bot.file_manager,
        lambda: bot.api_client,
    ):
        with pytest.raises(BotNotInitializedError):
            _ = access()
    await bot.close()
    await bot.close()


async def test_run_bot_owns_lifecycle(*, monkeypatch: pytest.MonkeyPatch) -> None:
    """The async entry point passes the validated token to Discord."""
    start = AsyncMock()
    monkeypatch.setattr(FGPBot, "start", start)
    await main.run_bot(config.Settings("test-token", 123))
    start.assert_awaited_once_with("test-token")


def test_main_loads_environment_before_running(
    *, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The synchronous entry point configures once and owns asyncio.run."""
    monkeypatch.setattr(main, "load_dotenv", MagicMock(return_value=True))
    monkeypatch.setattr(
        main, "load_settings", lambda: config.Settings("test-token", 123)
    )
    monkeypatch.setattr(main, "prepare_directories", MagicMock())
    monkeypatch.setattr(logging.config, "dictConfig", MagicMock())

    def run(coroutine: Coroutine[object, object, None]) -> None:
        coroutine.close()

    monkeypatch.setattr(asyncio, "run", run)
    assert main.main() == 0


@pytest.mark.parametrize("fail_extension", [True, False])
@pytest.mark.parametrize("local_extensions", [(), ("cogs.api_cog",)])
async def test_setup_and_resource_cleanup(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fail_extension: bool,
    local_extensions: tuple[str, ...],
) -> None:
    """Setup initializes shared resources and closes them on partial failure."""
    close_api = AsyncMock()
    client = double(MediaAPIClient, close=close_api)
    monkeypatch.setattr(
        APIConfig,
        "from_env",
        lambda: APIConfig("n", "k", "tests", "https://example.invalid"),
    )

    def make_client(_config: APIConfig) -> MediaAPIClient:
        return client

    monkeypatch.setattr(main, "MediaAPIClient", make_client)
    monkeypatch.setattr(main, "DATABASE_FILE", tmp_path / "test.db")
    bot = FGPBot(local_extensions=local_extensions)
    monkeypatch.setattr(
        bot,
        "load_extension",
        AsyncMock(
            side_effect=RuntimeError("extension failed") if fail_extension else None
        ),
    )
    monkeypatch.setattr(bot.tree, "sync", AsyncMock(return_value=[]))
    try:
        if fail_extension:
            with pytest.raises(RuntimeError, match="extension failed"):
                await bot.setup_hook()
            close_api.assert_awaited_once()
            with pytest.raises(RuntimeError, match="not connected"):
                _ = bot.db.conn
        else:
            # Exercise Discord's real import and registration path on normal startup.
            monkeypatch.delattr(bot, "load_extension")
            await bot.setup_hook()
            assert bot.api_client is client
            assert bot.file_manager.db is bot.file_repo
            assert bot.file_repo.database is bot.db
            assert tuple(bot.extensions) == main.DEFAULT_EXTENSIONS
    finally:
        await bot.close()


def test_local_extension_configuration(*, monkeypatch: pytest.MonkeyPatch) -> None:
    """Optional local modules are explicit, ordered and deduplicated."""
    monkeypatch.setenv("DISCORD_BOT_TOKEN", "test-token")
    monkeypatch.setenv("DISCORD_BOT_OWNER_ID", "123")
    monkeypatch.setenv("LOG_LEVEL", "INFO")
    monkeypatch.delenv("FGP_LOCAL_EXTENSIONS", raising=False)
    assert not config.load_settings().local_extensions
    monkeypatch.setenv(
        "FGP_LOCAL_EXTENSIONS", " local.extra, , local.other,local.extra "
    )
    assert config.load_settings().local_extensions == ("local.extra", "local.other")


async def test_run_bot_passes_optional_extensions(
    *, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The entry point forwards configured local modules to the bot constructor."""
    received: list[tuple[str, ...]] = []

    def build(*, local_extensions: tuple[str, ...], media_paths: MediaPaths) -> FGPBot:
        assert media_paths.drives == ()
        bot = FGPBot(local_extensions=local_extensions)
        received.append(local_extensions)
        return bot

    monkeypatch.setattr(main, "FGPBot", build)
    monkeypatch.setattr(FGPBot, "start", AsyncMock())
    await main.run_bot(
        config.Settings(
            "test-token", 123, local_extensions=("local.extra", "cogs.api_cog")
        )
    )
    assert received == [("local.extra", "cogs.api_cog")]
