"""Translate shared Windows database paths without migrating stored values."""

from dataclasses import dataclass
from pathlib import Path, PureWindowsPath


@dataclass(frozen=True)
class MediaPaths:
    """Map configured drive roots; empty mappings preserve native behavior."""

    drives: tuple[tuple[str, Path], ...] = ()

    def decode(self, value: str) -> Path:
        """Translate a Windows absolute path into its mounted Linux location."""
        if not self.drives:
            return Path(value)

        windows = PureWindowsPath(value)
        for drive, root in self.drives:
            if windows.is_absolute() and windows.drive.casefold() == drive.casefold():
                parts = windows.parts[1:]
                if ".." in parts:
                    msg = "Parent traversal in stored media path"
                    raise ValueError(msg)
                return root.joinpath(*parts)
        return Path(value)

    def encode(self, value: Path) -> str:
        """Keep newly stored paths usable by the unchanged Windows installation."""
        for drive, root in self.drives:
            if value.is_relative_to(root):
                relative = value.relative_to(root)
                if ".." in relative.parts:
                    msg = "Parent traversal in media path"
                    raise ValueError(msg)
                return str(PureWindowsPath(drive + "\\").joinpath(*relative.parts))
        if self.drives and value.is_absolute():
            msg = "Media path is outside configured shared drives"
            raise ValueError(msg)
        return str(value)

    def query(self, sql: str) -> str:
        """Use Windows case matching only for path columns with active mappings."""
        if not self.drives:
            return sql
        return sql.replace("file_path = ?", "file_path = ? COLLATE NOCASE").replace(
            "converted_path = ?", "converted_path = ? COLLATE NOCASE"
        )
