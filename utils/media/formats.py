"""Supported source suffixes and delivery format policy."""

IMAGE_SUFFIXES = frozenset({".jpg", ".jpeg", ".png", ".gif", ".webp"})
VIDEO_SUFFIXES = frozenset({".mp4", ".avi", ".mov", ".mkv", ".webm"})
MEDIA_SUFFIXES = IMAGE_SUFFIXES | VIDEO_SUFFIXES


def video_container(suffix: str) -> str:
    """Keep WebM and encode other supported video sources to MP4."""
    return "webm" if suffix == ".webm" else "mp4"
