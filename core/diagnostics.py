"""Diagnostics that exclude exception messages, requests and frame locals."""

import logging
from pathlib import Path
from traceback import walk_tb

import aiohttp
import discord

from core.exceptions import APIError


def log_operation_error(
    logger: logging.Logger, operation: str, error: BaseException, *, unexpected: bool
) -> None:
    """Log exception type, HTTP status and safe traceback locations when needed."""
    cause = error.__cause__
    original = cause or error
    status = (
        original.status
        if isinstance(
            original, (aiohttp.ClientResponseError, discord.HTTPException, APIError)
        )
        else None
    )
    locations: list[str] = []
    if unexpected:
        for frame, line in walk_tb(original.__traceback__):
            filename = Path(frame.f_code.co_filename).name
            locations.append(f"\n  {filename}:{line} in {frame.f_code.co_name}")
    logger.log(
        logging.ERROR if unexpected else logging.WARNING,
        "%s failed (%s, HTTP status %s)%s%s",
        operation,
        type(error).__name__,
        status,
        f" caused by {type(cause).__name__}" if cause is not None else "",
        "".join(locations),
    )
