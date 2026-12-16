"""Backs up and restores the SQLite files of a stopped Academix deployment."""

import argparse
from contextlib import closing
import datetime
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile


_MAIN = "academix.db"
_INBOX = "telegram-inbox.sqlite3"
_QUEUE = "academix.requests.sqlite3"
_MANIFEST = "manifest.json"
_MODES = ("legacy", "v1")


def _checksum(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def _copy_database(
    source: Path, destination: Path, *, standalone: bool = False,
) -> None:
    if not source.is_file() or source.stat().st_size == 0:
        raise ValueError(f"Missing or empty database: {source}")
    uri = source.resolve().as_uri() + "?mode=ro"
    if standalone:
        uri += "&immutable=1"
    with (
        closing(sqlite3.connect(uri, uri=True)) as original,
        closing(sqlite3.connect(destination)) as copy,
    ):
        original.backup(copy)
        # Each published file must be usable without WAL or SHM sidecars.
        copy.execute("PRAGMA journal_mode = DELETE")
        check = copy.execute("PRAGMA integrity_check").fetchall()
        if check != [("ok",)]:
            raise ValueError(f"SQLite integrity check failed: {source}")


def backup(
    main: Path, inbox: Path, destination: Path, *, version: str, mode: str,
) -> None:
    """Publishes checked snapshots of all databases with a manifest.

    The caller must stop all writers before this operation and keep them
    stopped until it completes. SQLite snapshots each file separately.
    """
    sources = {_MAIN: main, _INBOX: inbox}
    queue = main.with_suffix(".requests.sqlite3")
    if queue.exists() or queue.is_symlink():
        sources[_QUEUE] = queue
    resolved = {name: path.resolve() for name, path in sources.items()}
    identities = set()
    for path in resolved.values():
        stat = path.stat()
        identities.add((stat.st_dev, stat.st_ino))
    if len(identities) != len(resolved):
        raise ValueError("Database files must be distinct")

    if destination.exists() or destination.is_symlink():
        raise FileExistsError(destination)

    with tempfile.TemporaryDirectory(dir=destination.parent) as temp:
        staged = Path(temp) / "bundle"
        staged.mkdir(mode=0o700)
        files = {}
        for name, source in resolved.items():
            copy = staged / name
            _copy_database(source, copy)
            files[name] = {"source": str(source), "sha256": _checksum(copy)}
        created_at = datetime.datetime.now(datetime.timezone.utc)
        manifest = {
            "format_version": 1,
            "created_at_utc": created_at.isoformat(),
            "application_version": version,
            "delivery_mode": mode,
            "files": files,
        }
        (staged / _MANIFEST).write_text(
            json.dumps(manifest, indent=2) + "\n", encoding="utf-8",
        )
        staged.rename(destination)


def restore(bundle: Path, destination: Path) -> None:
    """Checks the complete saved bundle and restores it to a new directory."""
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(destination)
    manifest = json.loads((bundle / _MANIFEST).read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or manifest.get("format_version") != 1:
        raise ValueError("Unsupported backup format")
    files = manifest.get("files")
    if not isinstance(files, dict) or set(files) not in (
        {_MAIN, _INBOX}, {_MAIN, _INBOX, _QUEUE},
    ):
        raise ValueError("Invalid database list in backup manifest")

    with tempfile.TemporaryDirectory(dir=destination.parent) as temp:
        staged = Path(temp) / "restored"
        staged.mkdir(mode=0o700)
        for name, metadata in files.items():
            source = bundle / name
            if (not isinstance(metadata, dict)
                    or _checksum(source) != metadata.get("sha256")):
                raise ValueError(f"Backup checksum mismatch: {name}")
            _copy_database(source, staged / name, standalone=True)
        staged.rename(destination)


def main() -> None:
    """Runs the backup or restore command."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    save = commands.add_parser("backup")
    save.add_argument("--main", type=Path, required=True)
    save.add_argument("--inbox", type=Path, required=True)
    save.add_argument("--version", required=True)
    save.add_argument("--mode", choices=_MODES, required=True)
    save.add_argument("destination", type=Path)
    recover = commands.add_parser("restore")
    recover.add_argument("bundle", type=Path)
    recover.add_argument("destination", type=Path)
    args = parser.parse_args()
    try:
        if args.command == "backup":
            backup(
                args.main, args.inbox, args.destination,
                version=args.version, mode=args.mode,
            )
        else:
            restore(args.bundle, args.destination)
    except (OSError, sqlite3.Error, ValueError) as error:
        parser.exit(1, f"{args.command}: {error}\n")
    print(f"{args.command}: SQLite integrity_check ok ({args.destination})")


if __name__ == "__main__":
    main()
