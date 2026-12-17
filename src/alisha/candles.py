"""Completed candle records and deterministic evidence identities."""
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256

STEP, DAY = 300, 86400


def stamp(value: int) -> str:
    return datetime.fromtimestamp(value, UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def identity(*parts: str) -> str:
    return sha256("|".join(parts).encode()).hexdigest()


@dataclass(slots=True, frozen=True)
class Bar:
    at: int
    known: str
    id: str
    o: float
    h: float
    low: float
    c: float


def evidence(rows: list[Bar]) -> dict:
    checksum = sha256()
    for row in rows:
        checksum.update(bytes.fromhex(row.id))
    return {"first_observation": rows[0].id, "last_observation": rows[-1].id, "count": len(rows),
            "first_close": stamp(rows[0].at), "last_close": stamp(rows[-1].at),
            "source_available": max(bar.known for bar in rows), "id_sha256": checksum.hexdigest()}
