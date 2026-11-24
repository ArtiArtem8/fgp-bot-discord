"""Main entry point for the FGP Discord bot application.

Handles bot initialization, configuration loading, and event loop management.
Responsible for setting up command handlers, extensions, and core bot functionality.
"""

import asyncio
import logging
import logging.config
from typing import TYPE_CHECKING, override

from discord import Intents
from discord.ext import commands
from dotenv import load_dotenv

from config import (
    DATABASE_FILE,
    DISCORD_BOT_PREFIX,
    ROOT_DIR,
    TEMP_DIR,
    Settings,
    load_settings,
    logging_config,
    prepare_directories,
)
from core import (
    APIConfig,
    BotNotInitializedError,
    Database,
    FileManager,
    FileRepository,
    MediaAPIClient,
)
from core.discord_interaction_utils import report_command_error
from core.repositories.media_paths import MediaPaths

if TYPE_CHECKING:
    from collections.abc import Coroutine

logger = logging.getLogger("FGPBot")

intents = Intents.none()
intents.guilds = True
intents.guild_messages = True
intents.dm_messages = True
intents.message_content = True
intents.emojis_and_stickers = True
DEFAULT_EXTENSIONS = (
    "cogs.local_cog",
    "cogs.api_cog",
    "cogs.listener_cog",
    "cogs.no_prefix_cog",
)


class FGPBot(commands.Bot):
    """Core bot instance for handling Discord interactions and commands."""

    def __init__(
        self,
        *,
        local_extensions: tuple[str, ...] = (),
        media_paths: MediaPaths | None = None,
    ) -> None:
        """Initialize the bot instance with configured settings and file manager."""
        self._media_paths: MediaPaths = media_paths or MediaPaths()
        self._db: Database | None = None
        self._file_repo: FileRepository | None = None
        self._file_manager: FileManager | None = None
        self._api_client: MediaAPIClient | None = None
        self._extensions_to_load: tuple[str, ...] = tuple(
            dict.fromkeys((*DEFAULT_EXTENSIONS, *local_extensions))
        )
        super().__init__(command_prefix=DISCORD_BOT_PREFIX, intents=intents)
        _ = self.tree.error(report_command_error)

    @property
    def db(self) -> Database:
        """Get database instance.

        :return: Initialized database instance.
        :rtype: Database
        :raises BotNotInitializedError: If accessed before initialization.
        """
        if self._db is None:
            msg = "Database"
            raise BotNotInitializedError(msg)
        return self._db

    @property
    def file_repo(self) -> FileRepository:
        """Get file repository instance.

        :return: Initialized repository instance.
        :rtype: FileRepository
        :raises BotNotInitializedError: If accessed before initialization.
        """
        if self._file_repo is None:
            msg = "FileRepository"
            raise BotNotInitializedError(msg)
        return self._file_repo

    @property
    def file_manager(self) -> FileManager:
        """Get file manager instance.

        :return: Initialized file manager instance.
        :rtype: FileManager
        :raises BotNotInitializedError: If accessed before initialization.
        """
        if self._file_manager is None:
            msg = "FileManager"
            raise BotNotInitializedError(msg)
        return self._file_manager

    @property
    def api_client(self) -> MediaAPIClient:
        """Get API client instance.

        :return: Initialized API client instance.
        :rtype: MediaAPIClient
        :raises BotNotInitializedError: If accessed before initialization.
        """
        if self._api_client is None:
            msg = "APIClient"
            raise BotNotInitializedError(msg)
        return self._api_client

    @override
    async def setup_hook(self) -> None:
        """Async initialization hook for pre-connection setup."""
        try:
            logger.info("Loading extensions")

            config = APIConfig.from_env()
            self._api_client = MediaAPIClient(config)

            self._db = Database(DATABASE_FILE)
            await self._db.connect()

            self._file_repo = FileRepository(self.db, paths=self._media_paths)
            self._file_manager = FileManager(self.file_repo, compression_dir=TEMP_DIR)

            for extension in self._extensions_to_load:
                await self.load_extension(extension)
                logger.debug("Loaded extension: %s", extension)
            logger.info("Setup complete")
            cmds = await self.tree.sync()
            logger.info("Synced %d global commands", len(cmds))
            logger.debug("Synced commands: %s", cmds)
        except Exception:
            logger.exception("Error during setup")
            await self.cleanup_resources()
            raise

    async def cleanup_resources(self) -> None:
        """Cleanup all bot resources concurrently.

        Closes database and API client connections safely.
        Safe to call multiple times.
        """
        cleanup_tasks: list[Coroutine[object, object, None]] = []

        if self._db is not None:
            cleanup_tasks.append(self.db.close())

        if self._api_client is not None:
            cleanup_tasks.append(self.api_client.close())

        if cleanup_tasks:
            results: list[BaseException | None] = await asyncio.gather(
                *cleanup_tasks,
                return_exceptions=True,
            )
            for res in results:
                if isinstance(res, Exception):
                    logger.error("Error during cleanup: %s", res)

        logger.info("Resource cleanup complete")

    @override
    async def close(self) -> None:
        """Override close method to ensure proper cleanup."""
        try:
            await super().close()
        finally:
            await self.cleanup_resources()


async def run_bot(settings: Settings) -> None:
    """Async function to start the bot and manage resources."""
    logger.info("Starting FGPBot")

    bot = FGPBot(
        local_extensions=settings.local_extensions,
        media_paths=MediaPaths(settings.windows_drives),
    )
    bot.owner_id = settings.owner_id

    async with bot:
        await bot.start(settings.token)


def main() -> int:
    """Load configuration and own the event loop for the application."""
    _ = load_dotenv(ROOT_DIR / ".env")
    settings = load_settings()
    prepare_directories()
    logging.config.dictConfig(logging_config(settings))
    try:
        asyncio.run(run_bot(settings))
    except KeyboardInterrupt:
        logger.info("Bot shutdown requested")
    except Exception:
        logger.exception("Fatal error occurred")
        raise
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
