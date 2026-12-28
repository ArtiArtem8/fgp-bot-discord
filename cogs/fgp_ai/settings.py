"""Runtime configuration for the optional FGP AI extension."""

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, Self

from config import DATA_DIR, ROOT_DIR

type Provider = Literal["deepseek", "kobold"]


def _env_bool(name: str, *, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


@dataclass(frozen=True, slots=True)
class ContextOptions:
    """Independent context sources and image input for one user's channel."""

    dialogue: bool = True
    channel: bool = True
    guild: bool = False
    vision: bool = True

    @classmethod
    def from_env(cls, *, context_default: bool) -> Self:
        """Read per-source defaults and fall back to the global context switch."""
        return cls(
            dialogue=_env_bool("FGP_AI_DIALOGUE_CONTEXT", default=context_default),
            channel=_env_bool("FGP_AI_CHANNEL_CONTEXT", default=context_default),
            guild=_env_bool("FGP_AI_GUILD_CONTEXT"),
            vision=_env_bool("FGP_AI_VISION_ENABLED", default=True),
        )


@dataclass(frozen=True, slots=True)
class ProviderConfig:
    """Selected chat provider and its credentials."""

    name: Provider
    model: str
    api_key: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class AISettings:
    """Settings read once when Discord loads the extension."""

    provider: ProviderConfig
    prompt_file: Path
    use_context: bool
    context_options: ContextOptions
    save_memory: bool
    web_search: bool = False
    timezone: str | None = None

    @classmethod
    def from_env(cls) -> Self:
        """Validate provider configuration before the cog starts listening."""
        provider_name = os.getenv("FGP_AI_LLM_PROVIDER", "deepseek").strip().lower()
        match provider_name:
            case "deepseek" | "kobold":
                provider: Provider = provider_name
            case _:
                msg = "FGP_AI_LLM_PROVIDER must be deepseek or kobold"
                raise ValueError(msg)
        api_key = os.getenv("DEEPSEEK_API_KEY", "").strip()
        model = os.getenv("DEEPSEEK_MODEL", "deepseek-flash").strip()
        if provider == "deepseek":
            if not api_key:
                msg = "DEEPSEEK_API_KEY is required when FGP AI uses DeepSeek"
                raise ValueError(msg)
            if not model:
                msg = "DEEPSEEK_MODEL must contain the selected model name"
                raise ValueError(msg)

        configured_path = os.getenv("FGP_AI_PROMPT_FILE", "").strip()
        prompt_file = (
            ROOT_DIR / Path(configured_path).expanduser()
            if configured_path
            else DATA_DIR / "fgp_ai_prompt.txt"
        )
        use_context = _env_bool("FGP_AI_CONTEXT_BY_DEFAULT", default=True)
        timezone = os.getenv("FGP_AI_TIMEZONE", "").strip() or None
        return cls(
            provider=ProviderConfig(name=provider, model=model, api_key=api_key),
            prompt_file=prompt_file,
            use_context=use_context,
            context_options=ContextOptions.from_env(context_default=use_context),
            save_memory=_env_bool("FGP_AI_SAVE_MEMORY_BY_DEFAULT"),
            web_search=_env_bool("FGP_AI_WEB_SEARCH", default=provider == "deepseek"),
            timezone=timezone,
        )
