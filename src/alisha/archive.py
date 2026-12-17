"""Read-only access and integrity checks for external research databases."""
import sqlite3
from contextlib import closing, contextmanager
from hashlib import file_digest
from pathlib import Path


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def signature(path: Path) -> tuple:
    if any(Path(str(path) + suffix).exists() for suffix in ("-wal", "-shm", "-journal")):
        raise ValueError("Select a closed research database without SQLite sidecars.")
    state = path.stat()
    return state.st_dev, state.st_ino, state.st_size, state.st_mtime_ns


@contextmanager
def open_read_only(path: Path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        yield db
