"""Report native media tools and required encoders without starting the bot."""

import json
import platform
import shutil
import sqlite3
import subprocess
import sys


def tool_output(command: list[str]) -> str:
    """Run a fixed native diagnostic with a finite deadline."""
    result = subprocess.run(  # noqa: S603 -- fixed diagnostics, no shell
        command,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=20,
        check=True,
    )
    return result.stdout


def inspect_media_tools() -> tuple[dict[str, str], list[str]]:
    """Check executable presence, versions, encoders and the Matroska muxer."""
    versions = {"python": platform.python_version(), "sqlite": sqlite3.sqlite_version}
    issues: list[str] = []
    for name in ("ffmpeg", "ffprobe", "gifsicle"):
        executable = shutil.which(name)
        if executable is None:
            issues.append(f"{name} is missing from PATH")
            continue
        try:
            flag = "--version" if name == "gifsicle" else "-version"
            versions[name] = tool_output([executable, flag]).splitlines()[0]
            if name == "ffmpeg":
                issues.extend(check_ffmpeg(executable))
        except (OSError, subprocess.SubprocessError, IndexError) as error:
            issues.append(f"{name}: {error}")
    return versions, issues


def check_ffmpeg(executable: str) -> list[str]:
    """Check the encoder/container combinations used by the application."""
    encoders = tool_output([executable, "-hide_banner", "-encoders"]).split()
    issues = [
        f"ffmpeg encoder unavailable: {codec}"
        for codec in ("libx264", "libx265", "aac", "libvpx-vp9", "libopus")
        if codec not in encoders
    ]
    muxers = tool_output([executable, "-hide_banner", "-muxers"]).split()
    if "matroska" not in muxers:
        issues.append("ffmpeg Matroska muxer unavailable")
    return issues


def main() -> int:
    """Print diagnostics as JSON and fail when native capabilities are missing."""
    versions, issues = inspect_media_tools()
    _ = sys.stdout.write(
        json.dumps({"versions": versions, "issues": issues}, indent=2) + "\n"
    )
    return int(bool(issues))


if __name__ == "__main__":
    raise SystemExit(main())
