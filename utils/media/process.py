"""Run native media tools and reap them even after cancellation."""

import asyncio
import contextlib
import logging
import math
from asyncio.subprocess import Process
from collections.abc import Sequence
from pathlib import Path

from utils.media.errors import PreparationError, PreparationFailure
from utils.media.limits import ENCODING_DEADLINE
from utils.task_utils import finish_owned_task

logger = logging.getLogger(__name__)


async def run_media_command(
    command: Sequence[str],
    deadline_seconds: float | None = ENCODING_DEADLINE,
    *,
    cwd: Path | None = None,
) -> bytes:
    """Run a media tool, reaping the child on timeout, cancellation, or failure.

    :param command: Executable and arguments, passed without a shell.
    :param deadline_seconds: Override for the finite default timeout. Compression
        operations already have a deadline covering the queue and all subprocesses.
    :param cwd: Private working directory for tools that write relative files.
    :return: Standard output on success.
    :raises RuntimeError: If the tool exits unsuccessfully.
    """
    timeout = ENCODING_DEADLINE if deadline_seconds is None else deadline_seconds
    if not math.isfinite(timeout):
        msg = "Media command timeout must be finite"
        raise ValueError(msg)
    process: Process | None = None
    communication: asyncio.Task[tuple[bytes, bytes]] | None = None
    startup = asyncio.create_task(
        asyncio.create_subprocess_exec(
            *command,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=cwd,
        )
    )
    try:
        async with asyncio.timeout(timeout):
            try:
                process = await finish_owned_task(startup)
            except TimeoutError:
                raise
            except OSError as error:
                logger.warning(
                    "Could not start %s (%s, errno %s)",
                    Path(command[0]).name,
                    type(error).__name__,
                    error.errno,
                )
                raise PreparationError(
                    PreparationFailure.ENCODER_UNAVAILABLE
                ) from error
            communication = asyncio.create_task(process.communicate())
            stdout, _stderr = await asyncio.shield(communication)
    except BaseException:
        if process is None and not startup.cancelled() and startup.exception() is None:
            process = startup.result()
        if process is not None:
            await _reap_media_process(process, communication)
        raise
    if process.returncode != 0:
        logger.warning(
            "Media tool %s exited with status %s",
            Path(command[0]).name,
            process.returncode,
        )
        msg = f"{Path(command[0]).name} failed (exit {process.returncode})"
        raise RuntimeError(msg)
    return stdout


async def _reap_media_process(
    process: Process,
    communication: asyncio.Task[tuple[bytes, bytes]] | None,
) -> None:
    """Kill an owned child and wait for its pipes, including after late startup."""
    if process.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            process.kill()
    _ = await finish_owned_task(
        communication or asyncio.create_task(process.communicate())
    )
