"""View components for bot cogs."""

from .api_views import TagSearchModal, TagSearchView
from .local_views import FileInfoPaginationView

__all__ = ["FileInfoPaginationView", "TagSearchModal", "TagSearchView"]
