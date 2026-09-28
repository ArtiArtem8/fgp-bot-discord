"""Run every project quality gate using tools from the current Python environment."""

import os
import shutil
import subprocess
import sys
import sysconfig
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DRAFTS = frozenset(
    {
        "cogs/reshalo_cog.py",
        "cogs/reshalo_cog_multimodal.py",
        "core/models/weather.py",
        "core/repositories/weather_repository.py",
    }
)


def executable(name: str) -> str:
    """Find an installed environment tool, using PATH only for the uv launcher."""
    suffix = ".exe" if os.name == "nt" else ""
    candidate = Path(sysconfig.get_path("scripts")) / f"{name}{suffix}"
    if candidate.is_file():
        return str(candidate)
    if name == "uv" and (launcher := shutil.which(name)):
        return launcher
    msg = f"Missing {name}; run uv sync --locked first"
    raise FileNotFoundError(msg)


def source_files() -> list[str]:
    """Include production, tests and tooling while omitting exact local drafts."""
    paths = ["main.py", "config.py"]
    for directory in ("core", "cogs", "utils", "tests", "tools"):
        paths.extend(
            path.relative_to(ROOT).as_posix()
            for path in sorted((ROOT / directory).rglob("*.py"))
            if path.relative_to(ROOT).as_posix() not in DRAFTS
        )
    return paths


def quality_commands() -> list[list[str]]:
    """Build the complete, reproducible check list without altering the environment."""
    sources = source_files()
    return [
        [executable("uv"), "pip", "check", "--python", sys.executable],
        [executable("ruff"), "format", "--check", "."],
        [executable("ruff"), "check", "."],
        [executable("basedpyright"), "--pythonpath", sys.executable],
        [executable("ty"), "check", "--python", sys.executable],
        [executable("pylint"), "--fail-under=10", *sources],
        [
            executable("complexipy"),
            *sources,
            "--max-complexity-allowed",
            "15",
            "--failed",
        ],
        [executable("vulture"), *sources],
        [
            sys.executable,
            "-m",
            "pytest",
            "-m",
            "not benchmark",
            "--cov",
            "--cov-report=term:skip-covered",
        ],
        # Coverage tracing changes measured timings; benchmarks run uninstrumented.
        [sys.executable, "-m", "pytest", "-m", "benchmark"],
        [executable("uv"), "audit", "--locked"],
    ]


def main() -> int:
    """Run all gates and return failure if any gate fails."""
    failed: list[str] = []
    for command in quality_commands():
        _ = sys.stdout.write(
            f"\nRunning {Path(command[0]).name} {' '.join(command[1:3])}\n"
        )
        _ = sys.stdout.flush()
        # Executables and arguments are selected above, without shell interpolation.
        result = subprocess.run(command, cwd=ROOT, check=False)  # noqa: S603
        if result.returncode:
            failed.append(Path(command[0]).name)
    if failed:
        _ = sys.stderr.write(f"Failed gates: {', '.join(failed)}\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
