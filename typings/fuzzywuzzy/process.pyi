# The sequence overload of extractOne returns a pair or None, never a triple.

from collections.abc import Sequence

def extractOne(  # noqa: N802 - third-party public API name
    query: str,
    choices: Sequence[str],
    *,
    score_cutoff: int = 0,
) -> tuple[str, int] | None: ...
