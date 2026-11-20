"""Format history excerpts and split Discord replies."""

import re

CHUNK_SOFT_LIMIT = 1900


def shorten(text: str, limit: int) -> str:
    """Trim a history excerpt without a trailing partial word."""
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) <= limit:
        return text or "[пусто]"
    return text[:limit].rsplit(" ", 1)[0] + "…"


def _split_point(text: str, limit: int) -> int:
    for separator in ("\n\n", "\n", ". ", "! ", "? ", " "):
        cut = text.rfind(separator, 0, limit)
        if cut >= 0:
            if separator in {". ", "! ", "? "}:
                cut += 1
            return cut if cut >= limit // 2 else limit
    return limit


def split_for_discord(text: str) -> list[str]:
    """Prefer paragraph or sentence boundaries within Discord's message limit."""
    remaining = text.strip()
    if not remaining:
        return ["..."]

    chunks: list[str] = []
    while len(remaining) > CHUNK_SOFT_LIMIT:
        cut = _split_point(remaining, CHUNK_SOFT_LIMIT)
        chunks.append(remaining[:cut].rstrip())
        remaining = remaining[cut:].lstrip()
    chunks.append(remaining)
    return chunks
