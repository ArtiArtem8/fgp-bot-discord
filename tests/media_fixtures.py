"""Deterministic images and video metadata for native media tests."""

from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from random import Random

from PIL import Image, ImageDraw


@contextmanager
def textured_picture() -> Generator[Image.Image]:
    """Yield a deterministic scene with flat regions and high-frequency detail."""
    size = (1280, 960)
    # Seeded texture is for reproducible image fixtures.
    texture = Random(811).randbytes(size[0] * size[1])  # noqa: S311
    with (
        Image.frombytes("L", size, texture) as noise,
        Image.new("RGB", size, "#467195") as image,
        noise.convert("RGB") as grain,
        Image.blend(image, grain, 0.35) as scene,
    ):
        ink = ImageDraw.Draw(scene)
        ink.rounded_rectangle((110, 110, 930, 640), 75, outline="#ecd594", width=22)
        ink.ellipse((780, 380, 1120, 850), fill="#c15b3b")
        yield scene


def rotation_command(source: Path, destination: Path) -> list[str]:
    """Write a quarter-turn display matrix without changing encoded samples."""
    return [
        "ffmpeg",
        "-v",
        "error",
        "-display_rotation",
        "90",
        "-i",
        str(source),
        "-c",
        "copy",
        str(destination),
    ]
