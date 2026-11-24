"""Supported source suffixes and delivery format policy."""

IMAGE_SUFFIXES = frozenset({".jpg", ".jpeg", ".png", ".gif", ".webp"})
VIDEO_SUFFIXES = frozenset({".mp4", ".avi", ".mov", ".mkv", ".webm"})
MEDIA_SUFFIXES = IMAGE_SUFFIXES | VIDEO_SUFFIXES


def video_container(suffix: str) -> str:
    """Keep WebM and encode other supported video sources to MP4."""
    return "webm" if suffix == ".webm" else "mp4"


def attachment_name(suffix: str) -> str:
    """Use a neutral filename for the actual format of an API attachment."""
    if suffix == ".gif":
        return "animation.gif"
    if suffix in VIDEO_SUFFIXES:
        return f"video{suffix}"
    if suffix in IMAGE_SUFFIXES:
        return f"image{suffix}"
    return "media.bin"
