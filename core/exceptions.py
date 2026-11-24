"""Custom exceptions for the application."""

from enum import StrEnum

from utils.media.errors import PreparationFailure


class MediaFailure(StrEnum):
    """Stable reasons shared by preparation and delivery boundaries."""

    SIZE_LIMIT_EXCEEDED = "size_limit_exceeded"
    DOWNLOAD_FAILED = "download_failed"
    DOWNLOAD_TIMEOUT = "download_timeout"
    DOWNLOAD_LIMIT_EXCEEDED = "download_limit_exceeded"
    STORAGE_ERROR = "storage_error"
    DATABASE_ERROR = "database_error"
    DELIVERY_FORBIDDEN = "delivery_forbidden"
    DELIVERY_FAILED = "delivery_failed"
    DELIVERY_UNKNOWN = "delivery_unknown"
    INTERACTION_EXPIRED = "interaction_expired"
    STATUS_FORBIDDEN = "status_forbidden"
    STATUS_UNAVAILABLE = "status_unavailable"
    UNEXPECTED_ERROR = "unexpected_error"


# Messages are intentionally independent of the native/HTTP exception text.
MEDIA_FAILURE_TEXT: dict[MediaFailure | PreparationFailure, str] = {
    PreparationFailure.UNSUPPORTED_FORMAT: "This format cannot be prepared.",
    PreparationFailure.UNSUPPORTED_ANIMATION: "This animation cannot be compressed.",
    PreparationFailure.INVALID_MEDIA: "The media could not be read.",
    PreparationFailure.IMAGE_PIXEL_LIMIT: "The image exceeds the pixel limit.",
    PreparationFailure.INSUFFICIENT_BUDGET: "The encoding budget is too small.",
    MediaFailure.SIZE_LIMIT_EXCEEDED: "The file is still too large after compression.",
    PreparationFailure.ENCODER_UNAVAILABLE: "This format is temporarily unavailable.",
    PreparationFailure.ENCODING_FAILED: "The encoder could not prepare the media.",
    PreparationFailure.COMPRESSION_TIMEOUT: "Compression did not finish in time.",
    PreparationFailure.SOURCE_MISSING: "The source file is no longer available.",
    MediaFailure.DOWNLOAD_FAILED: "The media download failed.",
    MediaFailure.DOWNLOAD_TIMEOUT: "The media download did not finish in time.",
    MediaFailure.DOWNLOAD_LIMIT_EXCEEDED: "The media exceeds the download limit.",
    MediaFailure.STORAGE_ERROR: "The file could not be read or saved.",
    MediaFailure.DATABASE_ERROR: "The media database operation failed.",
    MediaFailure.DELIVERY_FORBIDDEN: "The bot cannot send media in this channel.",
    MediaFailure.DELIVERY_FAILED: "Discord rejected the attachment.",
    MediaFailure.DELIVERY_UNKNOWN: (
        "Discord did not confirm delivery. Check the channel before retrying."
    ),
    MediaFailure.INTERACTION_EXPIRED: "The private interaction is no longer available.",
    MediaFailure.STATUS_FORBIDDEN: "Discord denied access to the private response.",
    MediaFailure.STATUS_UNAVAILABLE: "The private response could not be updated.",
    MediaFailure.UNEXPECTED_ERROR: "The media operation could not be completed.",
}


class MediaError(Exception):
    """Report a typed failure with optional safe details."""

    def __init__(self, reason: MediaFailure | PreparationFailure) -> None:
        """Keep the reason available independently of presentation text."""
        self.reason: MediaFailure | PreparationFailure = reason
        super().__init__(reason.value)


class InvalidCategoryError(ValueError):
    """An upload requested an unknown media category."""


class EnvVarError(Exception):
    """Exception raised when a required environment variable is missing or invalid."""

    def __init__(self, var_name: str) -> None:
        """Initialize with the name of the missing or invalid environment variable.

        :param var_name: The name of the environment variable that is missing or invalid
        :type var_name: str
        """
        super().__init__(f"Missing required environment variable '{var_name}'.")
        self.var_name: str = var_name


class APIError(Exception):
    """Report an API failure with an optional numeric HTTP status."""

    def __init__(self, message: str, *, status: int | None = None) -> None:
        """Preserve the status without attaching the request or response body."""
        self.status: int | None = status
        super().__init__(message)


class BotNotInitializedError(RuntimeError):
    """Raised when bot resources are accessed before initialization."""

    def __init__(self, resource_name: str) -> None:
        """Initialize error with resource name.

        :param resource_name: Name of the resource that wasn't initialized.
        :type resource_name: str
        """
        message = (
            f"{resource_name} accessed before initialization. "
            "Ensure setup_hook has completed successfully."
        )
        super().__init__(message)


class FileTooLargeError(Exception):
    """Raised when file remains too large after compression."""

    def __init__(
        self, size_bytes: int, max_size: int, *, original_size: int | None = None
    ) -> None:
        """Initialize with file size details.

        :param int size_bytes: Actual file size in bytes
        :param int max_size: Maximum allowed size in bytes
        """
        self.size_bytes: int = size_bytes
        self.max_size: int = max_size
        self.original_size: int | None = original_size
        self.size_mb: float = size_bytes / (1024 * 1024)
        self.max_size_mb: float = max_size / (1024 * 1024)
        msg = (
            f"File size {self.size_mb:.1f}MB exceeds limit "
            f"{self.max_size_mb:.1f}MB after compression"
        )
        super().__init__(msg)


class NoReadyFileError(Exception):
    """Unsent records exist, but this request could not prepare a deliverable file."""

    def __init__(
        self, attempts: int, *, budget_exhausted: bool, detail: str | None = None
    ) -> None:
        """Describe a bounded preparation failure separately from an empty library."""
        message = (
            detail or f"Unsent files exist, but {attempts} preparation attempts failed."
        )
        if budget_exhausted:
            message += " More candidates remain; try again."
        super().__init__(message)
