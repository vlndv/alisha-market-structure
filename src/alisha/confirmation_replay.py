"""Prequential strict ALISHA replay. The publisher has no outcome reader."""
from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import asdict
from datetime import datetime
from heapq import heappop, heappush
from pathlib import Path
from time import perf_counter

from alisha.archive import digest, open_read_only, signature
from alisha.candles import DAY, STEP, identity
from alisha.confirmation_journal import Entry, Journal, Registration, verify
from alisha.confirmation_protocol import (
    PREDICTIVE,
    REPLAY,
    SCHEMA,
    SPEC_SHA,
    STRATEGY,
    VERSION,
    Observation,
    ReplayIngress,
    canonical,
    fingerprint,
)
from alisha.trade_confirmation import LANDMARK, SOURCE_SHA, STAGES, Engine, session, volatility

QUERY = """SELECT source_timestamp,first_available_timestamp,record_id,open_text,high_text,low_text,close_text
FROM observations WHERE instrument='XAUUSD' AND source='HISTDATA' AND price_basis='BID'
AND timeframe='M5' ORDER BY source_timestamp"""


def read_archive(path):
    with open_read_only(path) as db:
        for stamp, captured, uid, *prices in db.execute(QUERY):
            at = int(datetime.fromisoformat(stamp).timestamp())
            yield Observation.replay(at=at, source_id=uid, prices=tuple(float(x) for x in prices),
                                     archive_available_at=int(datetime.fromisoformat(captured).timestamp()))


class Publisher:
    """Consumes one eligible released candle at a time and commits before advancing."""

    def __init__(self, append, registration):
        self.append = append
        self.registration = registration
        self.ingress = ReplayIngress()
        self.engine = Engine(level=self._level, candidate=self.finished_candidate)
        self.counts = Counter()
        self.candidate_steps = {}
        self.finished = []
        self.landmarks = []
        self.pending = []
        self.session_counts = Counter()
        self.session_key = None
        self.segment_start = 0
        self.last_sweep = -LANDMARK
        self.first_at = 0
        self.obs = None
        self.bar = None

    def finished_candidate(self, candidate):
        self.finished.append(candidate)

    def _emit(self, kind, subject, discriminator, payload):
        uid = identity(SPEC_SHA, self.registration.source_sha256, kind, subject, str(discriminator))
        self.pending.append(Entry(uid, kind, subject, self.bar.at, self.obs.received_at, payload))

    def _level(self, level):
        self.counts["eligible_levels_published"] += 1
        self._emit("LEVEL", level.id, level.available,
                   {"level": asdict(level), "status": "NO_SETUP", "source": self.obs.provenance()})

    def _flush(self):
        for first in range(0, len(self.pending), 512):
            self.append(self.pending[first:first + 512], resume=True)
        self.pending.clear()

    def _finish_session(self):
        if self.session_key is None:
            return
        day, label = self.session_key
        if self.session_counts["eligible_opportunities"]:
            self.counts["distinct_eligible_sessions"] += 1
        self._emit("SESSION", f"{day}:{label}", 0, {"utc_day": day, "session": label, **self.session_counts})
        self.session_counts.clear()

    @staticmethod
    def _stop(candidate):
        if "MSS_CONFIRMED" not in {step.state for step in candidate.transitions}:
            return candidate.extreme
        edge = candidate.zone[0 if candidate.direction == 1 else 1]
        return max(candidate.extreme, edge) if candidate.direction == 1 else min(candidate.extreme, edge)

    def _packet(self, candidate, start, *, source_end=False):
        steps = candidate.transitions[start:]
        if not steps and not source_end:
            return
        if start == 0:
            self.counts["sweeps"] += 1
            self.session_counts["sweeps"] += 1
            self.last_sweep = self.bar.at
            heappush(self.landmarks, (candidate.sweep_at + LANDMARK, candidate.id, candidate))
        for step in steps:
            self.counts[f"stage:{step.state}"] += 1
        reached = [step.state for step in candidate.transitions if step.state in STAGES]
        ctx = candidate.context
        packet = {
            "schema": SCHEMA, "strategy": STRATEGY, "strategy_version": VERSION,
            "evidence_mode": REPLAY, "execution_authorized": False, "specification_hash": SPEC_SHA,
            "source_snapshot_sha256": self.registration.source_sha256, "source": self.obs.provenance(),
            "event_at": self.bar.at, "market_cutoff": self.bar.at, "sequence_id": candidate.id,
            "sweep_at": candidate.sweep_at, "level_id": candidate.level.id, "direction": candidate.direction,
            "stage": candidate.stage, "status": candidate.decision, "confirmed_stages": reached,
            "missing_stages": [name for name in STAGES[1:] if name not in reached],
            "transitions": [asdict(step) for step in steps],
            "directional_context": {"H4": ctx["H4"], "H1": ctx["H1"], "atr_bin": ctx["volatility"],
                                    "session": ctx["session"], "fingerprint": fingerprint(ctx)},
            "contradictions": [frame for frame in ("H1", "H4") if ctx[frame] == -candidate.direction],
            "invalidation_boundary": self._stop(candidate), "invalidation_rule": candidate.rules.invalidation,
            "statistical_status": PREDICTIVE, "independent_timestamp_status": "NOT_INDEPENDENTLY_WITNESSED",
            "outcome_status": "SEPARATE_WORKER" if candidate.decision == "SETUP_CONFIRMED" else "NOT_SCHEDULED",
            "coverage": "SOURCE_END_RIGHT_CENSORED" if source_end else "OBSERVED_TO_CUTOFF",
        }
        if start == 0:
            packet["initial_context_evidence"] = ctx
        self._emit("DECISION", candidate.id, f"{start}:{source_end}",
                   {"packet": packet, "packet_hash": fingerprint(packet)})
        if candidate.decision == "WAIT":
            self.candidate_steps[candidate.id] = len(candidate.transitions)
            self.counts["wait_publications"] += 1
        else:
            self.candidate_steps.pop(candidate.id, None)
            self.counts[f"terminal:{candidate.decision}"] += 1

    def _release_landmarks(self):
        while self.landmarks and self.landmarks[0][0] <= self.bar.at:
            due, uid, candidate = heappop(self.landmarks)
            eligible = (
                due == self.bar.at and self.segment_start <= candidate.sweep_at
                and candidate.decision not in {"INSUFFICIENT_DATA", "WAIT"}
            )
            if eligible:
                self.counts["eligible_landmarks"] += 1
                self._emit("LANDMARK", uid, due, {
                    "landmark_at": due, "direction": candidate.direction, "class": candidate.decision,
                    "atr_bin": candidate.context["volatility"], "invalidation_boundary": self._stop(candidate),
                    "source": self.obs.provenance(), "sweep_at": candidate.sweep_at, "coverage": "CONTIGUOUS",
                })
            else:
                self.counts["excluded_landmarks"] += 1

    def accept(self, observation, cutoff):
        previous = self.ingress.last
        if not self.ingress.accept(observation, cutoff):
            return
        self.obs, self.bar = observation, observation.bar()
        at = self.bar.at
        if self.first_at == 0:
            self.first_at = at
        if previous is None or previous.close_at != at - STEP:
            self.segment_start = at
        key = (at // DAY, session(at))
        if self.session_key != key:
            self._finish_session()
            self.session_key = key
        occupied = set(self.engine.active)
        self.engine.add(self.bar)
        self.counts["source_candles"] += 1
        self.session_counts["completed_candles"] += 1
        opportunities = sum(
            level.available <= at - STEP and level.id not in occupied for level in self.engine.calendar.active
        ) if self.engine.atr else 0
        self.counts["eligible_opportunities"] += opportunities
        self.session_counts["eligible_opportunities"] += opportunities
        for c in sorted([*self.finished, *self.engine.active.values()], key=lambda row: row.id):
            self._packet(c, self.candidate_steps.get(c.id, 0))
        self.finished.clear()
        self._release_landmarks()
        if (at % 900 == 0 and self.engine.ready and not self.engine.active
                and previous is not None and self.last_sweep < at - LANDMARK):
            self.counts["placebo_anchors"] += 1
            self._emit("LANDMARK", f"quarter-hour:{at}", "placebo", {
                "landmark_at": at, "class": "SESSION_PLACEBO",
                "atr_bin": volatility(self.engine.atr, previous.close), "source": self.obs.provenance(),
            })
        if self.pending:
            self._flush()

    def finish(self):
        if self.obs is None:
            raise ValueError("Replay source is empty")
        for c in sorted(self.engine.active.values(), key=lambda row: row.id):
            self._packet(c, self.candidate_steps[c.id], source_end=True)
            self.counts["right_censored_sequences"] += 1
        self.counts["landmarks_pending_at_source_end"] = len(self.landmarks)
        self._finish_session()
        self._emit("SEAL", "decisions", "end", {
            "first_close": self.first_at, "watermark": self.bar.at, "counts": dict(self.counts),
            "evidence_mode": REPLAY, "execution_authorized": False,
        })
        self._flush()
        return dict(self.counts)


def replay(source, destination):
    source = Path(source).resolve(strict=True)
    baseline = signature(source)
    if digest(source) != SOURCE_SHA:
        raise ValueError("Replay requires the pinned historical snapshot")
    journal = Journal(destination, Registration("decisions", SOURCE_SHA))
    started = perf_counter()
    with journal.writer() as append:
        publisher = Publisher(append, journal.registration)
        for observation in read_archive(source):
            publisher.accept(observation, observation.received_at)
        if publisher.counts["source_candles"] != 1214905:
            raise ValueError("Pinned snapshot candle identity differs")
        counts = publisher.finish()
    if signature(source) != baseline or digest(source) != SOURCE_SHA:
        raise ValueError("Immutable replay source changed")
    return {"decision_journal": verify(journal.path), "counts": counts, "elapsed_seconds": perf_counter() - started}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--decisions", type=Path, required=True)
    args = parser.parse_args()
    print(canonical(replay(args.snapshot, args.decisions)))


if __name__ == "__main__":
    main()
