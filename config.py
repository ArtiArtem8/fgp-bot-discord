"""Static application paths and explicit runtime configuration loading."""

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

from pydantic import TypeAdapter

DISCORD_BOT_PREFIX = "!fgp"
ROOT_DIR = Path(__file__).parent
REACT_CHANCE = 160
MAX_FILE_SIZE = 10 * 1024 * 1024
MAX_UPLOAD_SIZE = 100 * 1024 * 1024
DATA_DIR = ROOT_DIR / "data"
DATABASE_FILE = DATA_DIR / "file.db"
MEME_DIR = DATA_DIR / "memes"
PRIVATE_DIR = DATA_DIR / "private"
CONVERTED_DIR = DATA_DIR / "converted"
TEMP_DIR = DATA_DIR / "temp"
CATEGORY_MAP: dict[Path, str] = {MEME_DIR: "meme", PRIVATE_DIR: "private"}


@dataclass(frozen=True, slots=True)
class Settings:
    """Validated startup values; environment overrides dotenv defaults."""

    token: str = field(repr=False)
    owner_id: int
    log_filename: str = "fgp_bot.log"
    log_level: str = "INFO"
    local_extensions: tuple[str, ...] = ()
    windows_drives: tuple[tuple[str, Path], ...] = ()


def load_settings() -> Settings:
    """Read environment once at startup, rejecting missing or invalid values."""
    token = os.getenv("DISCORD_BOT_TOKEN", "")
    if not token.strip():
        msg = "Missing DISCORD_BOT_TOKEN"
        raise ValueError(msg)
    owner_id = int(os.getenv("DISCORD_BOT_OWNER_ID", "0"))
    level = os.getenv("LOG_LEVEL", "INFO").upper()
    if owner_id < 0 or level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
        msg = "Invalid owner ID or log level"
        raise ValueError(msg)
    local_extensions = tuple(
        dict.fromkeys(
            name
            for entry in os.getenv("FGP_LOCAL_EXTENSIONS", "").split(",")
            if (name := entry.strip())
        )
    )
    return Settings(
        token,
        owner_id,
        os.getenv("LOG_FILENAME", "fgp_bot.log"),
        level,
        local_extensions,
        parse_windows_drives(os.getenv("FGP_WINDOWS_DRIVES", "{}")),
    )


def prepare_directories() -> None:
    """Create application directories during startup, never during import."""
    for directory in (DATA_DIR, MEME_DIR, PRIVATE_DIR, CONVERTED_DIR, TEMP_DIR):
        directory.mkdir(parents=True, exist_ok=True)


def logging_config(settings: Settings) -> dict[str, object]:
    """Build the logging configuration from validated startup settings."""
    return {
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {
            "detailed": {
                "format": "{asctime} {levelname:<8} [{name}]: {message}",
                "datefmt": "%Y-%m-%d %H:%M:%S",
                "style": "{",
            },
            "simple": {
                "format": "[{levelname:<8}] {name}: {message}",
                "style": "{",
            },
        },
        "handlers": {
            "file_handler": {
                "class": "logging.handlers.RotatingFileHandler",
                "maxBytes": 10 * 1024 * 1024,
                "backupCount": 3,
                "encoding": "utf-8",
                "formatter": "detailed",
                "mode": "a",
                "filename": DATA_DIR / settings.log_filename,
                "level": settings.log_level,
            },
            "console": {
                "class": "logging.StreamHandler",
                "formatter": "simple",
                "level": settings.log_level,
            },
        },
        "root": {
            "handlers": ["file_handler", "console"],
            "level": settings.log_level,
        },
        "loggers": {
            "discord": {
                "handlers": ["file_handler", "console"],
                "level": ("ERROR", "INFO")[settings.log_level == "DEBUG"],
                "propagate": False,
            },
            "cogs": {
                "handlers": ["file_handler", "console"],
                "level": ("INFO", "DEBUG")[settings.log_level == "DEBUG"],
                "propagate": False,
            },
            "aiosqlite": {
                "handlers": ["file_handler"],
                "level": ("ERROR", "DEBUG")[settings.log_level == "DEBUG"],
                "propagate": False,
            },
        },
    }


def parse_windows_drives(value: str) -> tuple[tuple[str, Path], ...]:
    """Validate optional Windows drive to Linux mount mappings at startup."""
    data = TypeAdapter(dict[str, str]).validate_json(value, strict=True)
    result: list[tuple[str, Path]] = []
    for drive, root in data.items():
        mount = Path(root)
        if (
            re.fullmatch(r"[A-Za-z]:", drive) is None
            or not mount.is_absolute()
            or ".." in mount.parts
        ):
            msg = "Invalid Windows drive mapping"
            raise ValueError(msg)
        result.append((drive.upper(), mount))
    return tuple(result)
