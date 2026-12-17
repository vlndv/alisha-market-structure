"""Frozen provider-neutral and offline confirmation research contracts."""
from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass, replace
from hashlib import sha256
from math import ceil, isfinite
from statistics import NormalDist

from alisha.candles import Bar

STRATEGY = "ALISHA_V1_STRICT"
VERSION = "1.0.0"
SPEC_SHA = "73c9a219257ce49d4bdaa05cf9498845b2c36ba73e53d0070abf42e4bbf428fa"
REPLAY = "FORWARD_CHAINED_HISTORICAL_REPLAY"
RETROSPECTIVE = "RETROSPECTIVE_RESEARCH"
PROSPECTIVE = "GENUINE_PROSPECTIVE_OBSERVATION"
PREDICTIVE = "INSUFFICIENT_PROSPECTIVE_EVIDENCE"
SCHEMA = "RAGNATELA_PROSPECTIVE_CONFIRMATION_PACKET_V1"
HORIZONS = (1, 3, 9)
COSTS = (0, 2, 5, 10)
MIN_PAIRS = 30
MIN_WEEKS = 12
HEX = re.compile(r"[0-9a-f]{64}\Z")


def canonical(value):
    return json.dumps(value, allow_nan=False, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def fingerprint(value):
    return sha256(canonical(value).encode("ascii")).hexdigest()


def planned_effect():
    z = NormalDist().inv_cdf
    return ceil(((z(1 - 0.05 / 12) + z(0.8)) * 40 / 10) ** 2)


@dataclass(frozen=True, slots=True)
class Observation:
    instrument: str
    provider: str
    basis: str
    interval_seconds: int
    completed: bool
    close_at: int
    provider_at: int | None
    received_at: int
    source_id: str
    archive_available_at: int | None
    open: float
    high: float
    low: float
    close: float
    payload_hash: str = ""

    @classmethod
    def replay(cls, *, at, source_id, prices, archive_available_at=None, received_at=None):
        row = cls("XAUUSD", "HISTDATA", "BID", 300, True, at, None, at if received_at is None else received_at,
                  source_id, archive_available_at, *prices)
        return replace(row, payload_hash=row.fingerprint())

    def fingerprint(self):
        payload = asdict(self)
        payload.pop("payload_hash")
        return fingerprint(payload)

    def validate(self):
        prices = self.open, self.high, self.low, self.close
        if (self.instrument, self.basis, self.interval_seconds, self.completed) != ("XAUUSD", "BID", 300, True):
            raise ValueError("Expected a completed XAUUSD M5 BID observation")
        if (not self.provider or not HEX.fullmatch(self.source_id) or self.close_at <= 0 or self.close_at % 300
                or self.received_at < self.close_at
                or self.provider_at is not None and not self.close_at <= self.provider_at <= self.received_at
                or self.archive_available_at is not None and self.archive_available_at < self.close_at):
            raise ValueError("Invalid source identity or observation chronology")
        if (not all(isfinite(value) and value > 0 for value in prices)
                or not self.low <= min(self.open, self.close) <= max(self.open, self.close) <= self.high
                or self.payload_hash != self.fingerprint()):
            raise ValueError("Invalid observation price geometry or payload fingerprint")

    def bar(self):
        return Bar(self.close_at, str(self.received_at), self.source_id, self.open, self.high, self.low, self.close)

    def provenance(self):
        return {"provider": self.provider, "instrument": self.instrument, "basis": self.basis,
                "interval_seconds": self.interval_seconds, "candle_close_at": self.close_at,
                "provider_available_at": self.provider_at, "simulated_receipt_at": self.received_at,
                "archive_available_at": self.archive_available_at, "source_record_id": self.source_id,
                "source_receipt_hash": self.payload_hash}


class ReplayIngress:
    """Close-order validation at explicitly advanced simulated availability cutoffs."""

    def __init__(self):
        self.last = None

    def accept(self, observation, cutoff):
        observation.validate()
        if observation.received_at > cutoff or observation.close_at > cutoff:
            raise ValueError("Future observation is outside the released cutoff")
        prior = self.last
        if prior is not None:
            if observation.close_at == prior.close_at:
                if observation == prior:
                    return False
                raise ValueError("Correction may not replace a released candle")
            if observation.close_at < prior.close_at or observation.received_at < prior.received_at:
                raise ValueError("Out-of-order observation is behind the released watermark")
        self.last = observation
        return True
