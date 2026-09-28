"""Custom exceptions for the application."""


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
    """Exception raised for errors in API."""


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

    def __init__(self, size_bytes: int, max_size: int) -> None:
        """Initialize with file size details.

        :param int size_bytes: Actual file size in bytes
        :param int max_size: Maximum allowed size in bytes
        """
        self.size_bytes: int = size_bytes
        self.max_size: int = max_size
        self.size_mb: float = size_bytes / (1024 * 1024)
        self.max_size_mb: float = max_size / (1024 * 1024)
        msg = (
            f"File size {self.size_mb:.1f}MB exceeds limit "
            f"{self.max_size_mb:.1f}MB after compression"
        )
        super().__init__(msg)


class NoReadyFileError(Exception):
    """Unsent records exist, but this request could not prepare a deliverable file."""

    def __init__(self, attempts: int, *, budget_exhausted: bool) -> None:
        """Describe a bounded preparation failure separately from an empty library."""
        message = f"Unsent files exist, but {attempts} preparation attempts failed."
        if budget_exhausted:
            message += " More candidates remain; try again."
        super().__init__(message)
