"""Bounded channel dialogue with optional atomic JSON snapshots."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections import deque
from contextlib import ExitStack
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Literal, TypedDict

from pydantic import TypeAdapter

from utils.task_utils import finish_owned_task

from .text import shorten

_LOGGER = logging.getLogger(__name__)
_MAX_TURNS = 48
_MAX_SNAPSHOT_BYTES = 32 * 1024 * 1024


class Turn(TypedDict):
    """One stored user or assistant message in the existing JSON format."""

    role: Literal["user", "assistant"]
    content: str


_SNAPSHOT = TypeAdapter[dict[str, list[Turn]]](dict[str, list[Turn]])


class DialogueMemory:
    """Keep channel turns and serialize snapshot writes within this cog."""

    def __init__(self, path: Path) -> None:
        """Bind the store to its existing snapshot path."""
        self._path: Path = path
        self._turns: dict[int, deque[Turn]] = {}
        self._writable: bool = True
        self._save_lock: asyncio.Lock = asyncio.Lock()

    async def load(self) -> None:
        """Load memories before accepting messages, preserving unreadable files."""
        try:
            self._turns = await asyncio.to_thread(self._read)
        except FileNotFoundError:
            return
        except (OSError, ValueError) as error:
            self._writable = False
            _LOGGER.warning(
                "FGP AI memory snapshot could not be loaded (%s)", type(error).__name__
            )

    def _read(self) -> dict[int, deque[Turn]]:
        with self._path.open("rb") as file:
            raw = file.read(_MAX_SNAPSHOT_BYTES + 1)
        if len(raw) > _MAX_SNAPSHOT_BYTES:
            msg = "Memory snapshot exceeds size limit"
            raise ValueError(msg)
        snapshot = _SNAPSHOT.validate_json(raw, strict=True)
        return {
            int(channel): deque(turns, maxlen=_MAX_TURNS)
            for channel, turns in snapshot.items()
            if turns
        }

    def turns(self, channel_id: int) -> tuple[Turn, ...]:
        """Return the current order of turns in one channel."""
        memory = self._turns.get(channel_id)
        return tuple(memory) if memory is not None else ()

    def add_exchange(self, channel_id: int, question: str, answer: str) -> None:
        """Append a complete exchange and evict the oldest turns as needed."""
        memory = self._turns.setdefault(channel_id, deque(maxlen=_MAX_TURNS))
        memory.append({"role": "user", "content": question})
        memory.append({"role": "assistant", "content": answer})

    def clear(self, channel_id: int) -> bool:
        """Clear a channel and report whether any turns were present."""
        return self._turns.pop(channel_id, None) is not None

    def forget(
        self, channel_id: int, indices: list[int]
    ) -> tuple[list[int], list[int]]:
        """Remove selected one-based positions and return valid and invalid indices."""
        turns = self.turns(channel_id)
        requested = set(indices)
        valid = {i for i in requested if 1 <= i <= len(turns)}
        if valid:
            remaining = (turn for i, turn in enumerate(turns, 1) if i not in valid)
            self._turns[channel_id] = deque(remaining, maxlen=_MAX_TURNS)
            if not self._turns[channel_id]:
                _ = self.clear(channel_id)
        return sorted(valid), sorted(requested - valid)

    def describe(self, channel_id: int) -> str:
        """Format a short, numbered preview of the channel's dialogue."""
        turns = self.turns(channel_id)
        if not turns:
            return (
                "Память пуста.\n"
                "`ФГП настройки` — переключить источники контекста.\n"
                "`ФГП используй контекст: твой текст` — запрос контекста."
            )
        lines = ["Краткий список памяти по каналу:"]
        for i, turn in enumerate(turns, 1):
            role = "юзер" if turn["role"] == "user" else "бот"
            lines.append(f"{i}. [{role}] {shorten(turn['content'], 160)}")
        lines.extend(
            (
                "",
                "`ФГП забудь 2, 5, 7` — удалить записи.",
                "`ФГП забудь контекст` — очистить всё.",
            )
        )
        return "\n".join(lines)

    async def persist(self) -> bool:
        """Atomically save the current dialogue and keep the old file on failure."""
        if not self._writable:
            return False
        async with self._save_lock:
            snapshot = {
                str(channel): list(turns)
                for channel, turns in self._turns.items()
                if turns
            }
            writer = asyncio.create_task(asyncio.to_thread(self._write, snapshot))
            try:
                await finish_owned_task(writer)
            except (OSError, ValueError) as error:
                _LOGGER.warning(
                    "FGP AI memory snapshot could not be saved (%s)",
                    type(error).__name__,
                )
                return False
            return True

    def _write(self, snapshot: dict[str, list[Turn]]) -> None:
        payload = json.dumps(snapshot, ensure_ascii=False, indent=2).encode()
        if len(payload) > _MAX_SNAPSHOT_BYTES:
            msg = "Memory snapshot exceeds size limit"
            raise ValueError(msg)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        with ExitStack() as cleanup:
            with NamedTemporaryFile(
                mode="wb", suffix=".tmp", dir=self._path.parent, delete=False
            ) as file:
                pending = Path(file.name)
                _ = cleanup.callback(pending.unlink, missing_ok=True)
                _ = file.write(payload)
                file.flush()
                os.fsync(file.fileno())
            _ = pending.replace(self._path)
