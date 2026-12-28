"""Chat Completions requests for the configured FGP AI provider."""

from __future__ import annotations

import asyncio
import logging
import re
from http import HTTPStatus
from typing import TYPE_CHECKING, Literal, TypedDict

import aiohttp
from pydantic import JsonValue, TypeAdapter

if TYPE_CHECKING:
    from collections.abc import Sequence

    from .settings import AISettings

KOBOLD_URL = "http://127.0.0.1:5001/v1/chat/completions"
DEEPSEEK_URL = "https://api.deepseek.com/chat/completions"
_MAX_REPLY_BYTES = 1024 * 1024
_MAX_TOKENS = 3300
_JSON = TypeAdapter[JsonValue](JsonValue)
_THINK = re.compile(r"<think>.*?</think>", re.IGNORECASE | re.DOTALL)
_SEARCH_KINDS = frozenset(
    {"search", "deep_search", "image_search", "deep_image_search"}
)
_LOGGER = logging.getLogger(__name__)


class TextPart(TypedDict):
    """Text content in a Chat Completions request."""

    type: Literal["text"]
    text: str


class ImageURL(TypedDict):
    """Inline image source accepted by the provider."""

    url: str


class ImagePart(TypedDict):
    """Image content carried only in the current user message."""

    type: Literal["image_url"]
    image_url: ImageURL


class LLMMessage(TypedDict):
    """Supported role and content shapes at the HTTP boundary."""

    role: Literal["system", "user", "assistant"]
    content: str | list[TextPart | ImagePart]


def decode_reply(raw: bytes) -> str:
    """Extract usable text from the first provider choice."""
    data = _JSON.validate_json(raw)
    choices = data.get("choices") if isinstance(data, dict) else None
    first = choices[0] if isinstance(choices, list) and choices else None
    message = first.get("message") if isinstance(first, dict) else None
    content = message.get("content") if isinstance(message, dict) else None
    if isinstance(content, str):
        cleaned = _THINK.sub("", content).strip()
        if cleaned:
            return cleaned
    msg = "Model returned no usable text"
    raise ValueError(msg)


def count_web_searches(raw: bytes) -> int:
    """Count server-side web search calls in a DeepSeek reply."""
    data = _JSON.validate_json(raw)
    choices = data.get("choices") if isinstance(data, dict) else None
    first = choices[0] if isinstance(choices, list) and choices else None
    message = first.get("message") if isinstance(first, dict) else None
    if not isinstance(message, dict):
        return 0
    steps = message.get("server_tool_calls")
    if not isinstance(steps, list):
        return 0
    searches = 0
    for step in steps:
        if not isinstance(step, dict):
            continue
        calls = step.get("calls")
        if not isinstance(calls, list):
            continue
        for call in calls:
            if isinstance(call, dict) and call.get("kind") in _SEARCH_KINDS:
                searches += 1
    return searches


class ChatClient:
    """Own a shared HTTP session and bound concurrent model requests."""

    def __init__(self, settings: AISettings) -> None:
        """Bind provider settings for the lifetime of the extension."""
        self._settings: AISettings = settings
        self._slots: asyncio.Semaphore = asyncio.Semaphore(2)
        self._session: aiohttp.ClientSession = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=900)
        )

    async def close(self) -> None:
        """Close outgoing provider connections when the extension unloads."""
        await self._session.close()

    async def complete(self, messages: Sequence[LLMMessage]) -> str:
        """Send a chat request and read a bounded response."""
        url, payload, headers = self._request(messages)
        async with (
            asyncio.timeout(900),
            self._slots,
            self._session.post(
                url, json=payload, headers=headers, allow_redirects=False
            ) as response,
        ):
            if response.status != HTTPStatus.OK:
                msg = f"{self._settings.provider} HTTP {response.status}"
                raise RuntimeError(msg)
            body = bytearray()
            async for chunk in response.content.iter_chunked(64 * 1024):
                body.extend(chunk)
                if len(body) > _MAX_REPLY_BYTES:
                    msg = "Model response exceeds size limit"
                    raise ValueError(msg)
        raw = bytes(body)
        answer = decode_reply(raw)
        if self._settings.provider == "deepseek" and self._settings.web_search:
            searches = count_web_searches(raw)
            if searches:
                _LOGGER.info("FGP AI: web_search used, searches=%d", searches)
            else:
                _LOGGER.info("FGP AI: web_search not used")
        return answer

    def _request(
        self, messages: Sequence[LLMMessage]
    ) -> tuple[str, dict[str, object], dict[str, str]]:
        payload: dict[str, object] = {
            "messages": list(messages),
            "top_p": 0.92,
            "presence_penalty": 0.15,
            "frequency_penalty": 0.35,
            "max_tokens": _MAX_TOKENS,
            "stream": False,
        }
        if self._settings.provider == "deepseek":
            if self._settings.web_search:
                payload["tools"] = [{"type": "deepseek_web_search"}]
            payload.update(
                model=self._settings.model,
                temperature=1.2,
                thinking={"type": "disabled"},
            )
            return (
                DEEPSEEK_URL,
                payload,
                {"Authorization": f"Bearer {self._settings.api_key}"},
            )
        payload.update(
            temperature=1.5,
            min_p=0.05,
            repeat_last_n=-1,
            repeat_penalty=1.18,
            dry_multiplier=0.8,
            dry_base=1.75,
            dry_allowed_length=2,
            dry_penalty_last_n=-1,
            extra_body={"chat_template_kwargs": {"enable_thinking": False}},
        )
        return KOBOLD_URL, payload, {}
