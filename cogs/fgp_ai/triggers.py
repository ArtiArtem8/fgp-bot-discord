"""Parse the text commands following the FGP bot trigger."""

import re
from typing import Literal, TypedDict

TRIGGER_RE = re.compile(
    r"^\s*фгп\b\s*[:,.-]?\s*(.*)$",
    re.IGNORECASE | re.DOTALL,
)

_CONTEXT_SUFFIX = r"\b\s*[:,.-]?\s*(.*)$"

USE_CONTEXT_RE = re.compile(
    r"^\s*(?:ик|(?:используй|учти)\s+контекст|\u0441\s+контекстом|контекст)"
    + _CONTEXT_SUFFIX,
    re.IGNORECASE | re.DOTALL,
)

NO_CONTEXT_RE = re.compile(
    r"^\s*(?:бк|без\s+контекста|без\s+памяти|no\s+context)" + _CONTEXT_SUFFIX,
    re.IGNORECASE | re.DOTALL,
)

SHOW_MEMORY_RE = re.compile(
    r"^\s*(?:пм|память|покажи\s+(?:память|контекст)|список\s+памяти)\s*$",
    re.IGNORECASE,
)

CLEAR_MEMORY_RE = re.compile(
    r"^\s*(?:зк|(?:забудь|очисти|сбрось)\s+(?:контекст|память))\s*$",
    re.IGNORECASE,
)

FORGET_ITEMS_RE = re.compile(
    r"^\s*(?:зп|забудь|удали)\s+(?:сообщения?\s+)?([\d,\s]+)\s*$",
    re.IGNORECASE,
)


class ErrorAction(TypedDict):
    """Rejected input with an actionable user-facing message."""

    kind: Literal["error"]
    message: str


class SettingsAction(TypedDict):
    """Open the personal settings panel."""

    kind: Literal["settings"]


class ShowMemoryAction(TypedDict):
    """Display the channel's dialogue entries."""

    kind: Literal["show_memory"]


class ClearMemoryAction(TypedDict):
    """Remove the channel's dialogue entries."""

    kind: Literal["clear_memory"]


class ForgetAction(TypedDict):
    """One-based memory indexes to remove."""

    kind: Literal["forget_items"]
    indices: list[int]


class ChatAction(TypedDict):
    """Current text and the request's explicit context policy."""

    kind: Literal["chat"]
    use_context: bool
    user_text: str


type TriggerAction = (
    ErrorAction
    | SettingsAction
    | ShowMemoryAction
    | ClearMemoryAction
    | ForgetAction
    | ChatAction
)


def _parse_indices(raw: str) -> list[int]:
    result: list[int] = []
    seen: set[int] = set()

    for match in re.finditer(r"\d+", raw):
        num = int(match.group())
        if num > 0 and num not in seen:
            seen.add(num)
            result.append(num)

    return result


def parse_trigger_body(body: str, *, context_default: bool) -> TriggerAction:
    """Resolve compatibility commands and one-shot context overrides."""
    body = body.strip()

    if body.casefold() in {"настройки", "settings"}:
        return {"kind": "settings"}

    if not body:
        return {
            "kind": "error",
            "message": "После `ФГП` нужен текст.",
        }

    if SHOW_MEMORY_RE.fullmatch(body):
        return {"kind": "show_memory"}

    if CLEAR_MEMORY_RE.fullmatch(body):
        return {"kind": "clear_memory"}

    if forget_match := FORGET_ITEMS_RE.fullmatch(body):
        return _forget_action(forget_match.group(1))
    return _chat_action(body, context_default=context_default)


def _forget_action(raw_indices: str) -> ForgetAction | ErrorAction:
    indices = _parse_indices(raw_indices)
    if not indices:
        return {
            "kind": "error",
            "message": "Нужны номера, например: `ФГП забудь 2, 5, 7`",
        }
    return {"kind": "forget_items", "indices": indices}


def _chat_action(body: str, *, context_default: bool) -> ChatAction | ErrorAction:
    for pattern, use_context, label in (
        (NO_CONTEXT_RE, False, "без контекста"),
        (USE_CONTEXT_RE, True, "используй контекст"),
    ):
        match = pattern.match(body)
        if match is None:
            continue
        text = match.group(1).strip()
        if not text:
            return {"kind": "error", "message": f"После `{label}` нужен текст."}
        return {"kind": "chat", "use_context": use_context, "user_text": text}
    return {"kind": "chat", "use_context": context_default, "user_text": body}
