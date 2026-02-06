"""View components for bot cogs."""

from .api_views import TagSearchModal, TagSearchView
from .local_views import (
    CompressionConfirmationView,
    CompressionOptionView,
    FileInfoPaginationView,
    SendingConfirmationView,
)

__all__ = [
    "CompressionConfirmationView",
    "CompressionOptionView",
    "FileInfoPaginationView",
    "SendingConfirmationView",
    "TagSearchModal",
    "TagSearchView",
]
