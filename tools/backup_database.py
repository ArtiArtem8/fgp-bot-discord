"""Create a verified SQLite backup, including committed WAL contents."""

import argparse
import sqlite3
from contextlib import closing
from pathlib import Path


def backup_database(source: Path, destination: Path) -> None:
    """Back up a readable database without replacing an existing destination.

    This snapshots SQLite only. Stop the bot and archive media directories with
    the backup when a mutually consistent database/filesystem snapshot is needed.
    """
    uri = source.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=10)) as original:
        with destination.open("xb"):
            pass
        try:
            with closing(sqlite3.connect(destination)) as copied:
                original.backup(copied)
                verify_backup(copied)
        except BaseException:
            destination.unlink(missing_ok=True)
            raise


def verify_backup(connection: sqlite3.Connection) -> None:
    """Reject damaged pages or broken foreign keys before retaining the backup."""
    integrity = connection.execute("PRAGMA integrity_check").fetchall()
    foreign_keys = connection.execute("PRAGMA foreign_key_check").fetchall()
    if integrity != [("ok",)] or foreign_keys:
        msg = "Backup verification failed"
        raise RuntimeError(msg)


# Argparse populates this typed boundary record; it has no behavioral methods.
# pylint: disable-next=too-few-public-methods
class BackupArguments(argparse.Namespace):
    """Typed fields populated and validated at the argparse boundary."""

    source: object = None
    destination: object = None


def main() -> int:
    """Accept explicit source and output paths; never load credentials or the bot."""
    parser = argparse.ArgumentParser(description=__doc__)
    _ = parser.add_argument("source", type=Path)
    _ = parser.add_argument("destination", type=Path)
    arguments = BackupArguments()
    _ = parser.parse_args(namespace=arguments)
    source = arguments.source
    destination = arguments.destination
    if not isinstance(source, Path) or not isinstance(destination, Path):
        msg = "Expected filesystem paths"
        raise TypeError(msg)
    backup_database(source, destination)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
