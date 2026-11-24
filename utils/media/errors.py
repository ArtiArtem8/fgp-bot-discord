"""Failures raised by native media preparation."""

from enum import StrEnum


class PreparationFailure(StrEnum):
    """Stable reasons from decoding and encoding."""

    UNSUPPORTED_FORMAT = "unsupported_format"
    UNSUPPORTED_ANIMATION = "unsupported_animation"
    INVALID_MEDIA = "invalid_media"
    IMAGE_PIXEL_LIMIT = "image_pixel_limit"
    INSUFFICIENT_BUDGET = "insufficient_budget"
    ENCODER_UNAVAILABLE = "encoder_unavailable"
    ENCODING_FAILED = "encoding_failed"
    COMPRESSION_TIMEOUT = "compression_timeout"
    SOURCE_MISSING = "source_missing"


class PreparationError(ValueError):
    """A media operation could not produce a candidate."""

    def __init__(self, reason: PreparationFailure, detail: str = "") -> None:
        """Preserve a reason and optional diagnostic text."""
        self.reason: PreparationFailure = reason
        super().__init__(detail or reason.value)
