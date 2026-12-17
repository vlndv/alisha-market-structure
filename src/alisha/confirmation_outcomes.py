"""Separate, source-bound outcome worker for sealed historical decision replays."""
from __future__ import annotations

import argparse
import json
from array import array
from collections import Counter, defaultdict
from pathlib import Path
from time import perf_counter

from alisha.archive import digest, signature
from alisha.candles import DAY, STEP, identity
from alisha.confirmation_journal import (
    Entry,
    Journal,
    Registration,
    head,
    read_journal,
    registration_of,
    verify,
)
from alisha.confirmation_protocol import (
    COSTS,
    HORIZONS,
    MIN_PAIRS,
    MIN_WEEKS,
    PREDICTIVE,
    REPLAY,
    SPEC_SHA,
    ReplayIngress,
    canonical,
    fingerprint,
    planned_effect,
)
from alisha.confirmation_replay import read_archive
from alisha.trade_confirmation import SOURCE_SHA, WEEK
from alisha.trade_confirmation_statistics import MAX_WINDOW, Anchor, PriceHistory, describe, match


class ReleasedPrices(PriceHistory):
    def __init__(self):
        super().__init__()
        self.receipts = array("q")
        self.ingress = ReplayIngress()

    def add_observation(self, observation, cutoff):
        if self.ingress.accept(observation, cutoff):
            self.add(observation.bar())
            self.receipts.append(observation.received_at)

    def mature(self, at, direction, boundary, hours, *, decision_available, released_through):
        end = at + hours * 3600
        if not self.times or end > released_through or end > self.times[-1]:
            return None
        i = self.window(at, end)
        if i is None:
            return {"status": "CENSORED", "reason": "M5_GAP", "available": released_through, "marks": None}
        j = i + (end - at) // STEP
        available = max(end, self.receipts[j], decision_available)
        if available > released_through:
            return None
        if self.receipts[i + 1] <= decision_available:
            return {"status": "CENSORED", "reason": "FIRST_FUTURE_CLOSE_ALREADY_AVAILABLE",
                    "available": available, "marks": None}
        marks = self.outcome(at, direction, boundary, hours)
        return {"status": "MATURED", "reason": None, "available": available, "marks": marks | {
            "raw_directional_bid_bps": marks["return_bps"],
            "hypothetical_bid_cost_bps": {str(cost): marks["return_bps"] - cost for cost in COSTS},
            "invalidation_censored": marks["invalidation_seconds"] is None,
            "source_quality": "PINNED_CONTIGUOUS_COMPLETED_M5_BID",
        }}


def schedule(db, prices):
    """Enroll from committed packets only. Matching sees eligibility and context, never prices."""
    tasks, cohorts = [], defaultdict(list)
    first, last = prices.times[0], prices.times[-1]
    for row in db.execute("SELECT * FROM journal WHERE kind IN ('DECISION','LANDMARK') ORDER BY seq"):
        data = json.loads(row["payload"])
        if row["kind"] == "DECISION":
            packet = data["packet"]
            if fingerprint(packet) != data["packet_hash"]:
                raise ValueError("Frozen decision packet hash differs")
            if packet["status"] == "SETUP_CONFIRMED":
                tasks.append((row, packet["direction"], packet["invalidation_boundary"], "CONFIRMATION_CLOSE"))
            continue
        at = data["landmark_at"]
        placebo = data["class"] == "SESSION_PLACEBO"
        stop = data.get("invalidation_boundary")
        if not placebo:
            tasks.append((row, data["direction"], stop, "STRUCTURAL_LANDMARK"))
        if not (first + DAY <= at and at + MAX_WINDOW < last - DAY
                and prices.window(at, at + MAX_WINDOW) is not None):
            continue
        kind = "complete" if data["class"] == "SETUP_CONFIRMED" else "placebo" if placebo else "incomplete"
        for side in (1, -1) if placebo else (data["direction"],):
            cohorts[kind].append(Anchor(row["id"], at, side, data["atr_bin"], stop))
    return tasks, cohorts


def explore(prices, cohorts):
    comparisons = {}
    for name in ("incomplete", "placebo"):
        pairs = match(cohorts["complete"], cohorts[name], same_volatility=True)
        weeks = len({(first.at + 3 * DAY) // WEEK for first, _ in pairs})
        horizons = {}
        for hours in HORIZONS:
            differences = [
                prices.outcome(a.at, a.side, a.stop, hours)["return_bps"]
                - prices.outcome(b.at, b.side, b.stop, hours)["return_bps"] for a, b in pairs
            ]
            horizons[str(hours)] = describe(differences)
        comparisons[name] = {"pairs": len(pairs), "weeks": weeks, "exploratory_bps": horizons,
                             "confidence_intervals": None, "adjusted_p_values": None,
                             "anchor_ids": [[a.uid, b.uid] for a, b in pairs]}
    return {"status": PREDICTIVE, "evidence_mode": REPLAY, "independent_observations": 0, "independent_pairs": 0,
            "minimum_pairs": MIN_PAIRS, "minimum_weeks": MIN_WEEKS, "planning_effective_count": planned_effect(),
            "execution_authorized": False, "comparisons": comparisons,
            "historical_eligible_cohorts": {kind: len(rows) for kind, rows in cohorts.items()}}


def _entries(tasks, prices, cutoff):
    counts = Counter()
    pending = []
    for row, side, stop, basis in tasks:
        for h in HORIZONS:
            end = row["at"] + h * 3600
            result = prices.mature(row["at"], side, stop, h, decision_available=row["available"],
                                   released_through=cutoff)
            counts[result["status"] if result else "PENDING"] += 1
            if result is None:
                continue
            uid = identity(SPEC_SHA, row["id"], str(h), "BID_OUTCOME")
            pending.append(Entry(uid, "OUTCOME", row["id"], end, result["available"], result | {
                "decision_id": row["id"], "decision_hash": row["hash"], "decision_market_at": row["at"],
                "decision_recorded_ns": row["recorded_ns"], "horizon_hours": h, "direction": side,
                "anchor_type": basis, "source_sha256": SOURCE_SHA, "evidence_mode": REPLAY,
                "execution_authorized": False,
            }))
    return sorted(pending, key=lambda x: (x.available, x.at, x.id)), dict(counts)


def run(source, decision_path, outcome_path):
    started = perf_counter()
    source = Path(source).resolve(strict=True)
    pinned = signature(source)
    if digest(source) != SOURCE_SHA:
        raise ValueError("Outcome worker requires the pinned replay source")
    decision = verify(decision_path)
    if not decision["sealed"] or decision["source_sha256"] != SOURCE_SHA or decision["parent_head"] is not None:
        raise ValueError("Outcome worker requires a sealed isolated decision journal")
    prices = ReleasedPrices()
    with read_journal(decision_path) as db:
        db.execute("BEGIN")
        seal = head(db)
        if seal["hash"] != decision["head"] or registration_of(db).channel != "decisions":
            raise ValueError("Decision journal changed after validation")
        watermark = json.loads(seal["payload"])["watermark"]
        for observation in read_archive(source):
            if observation.received_at > watermark:
                break
            prices.add_observation(observation, watermark)
        if prices.times[-1] != watermark:
            raise ValueError("Outcome source and decision watermarks differ")
        tasks, enrolled = schedule(db, prices)
    analysis = explore(prices, enrolled)
    entries, counts = _entries(tasks, prices, watermark)
    outcome = Journal(outcome_path, Registration("outcomes", SOURCE_SHA, parent_head=decision["head"]))
    with outcome.writer() as append:
        for i in range(0, len(entries), 512):
            append(entries[i:i + 512], resume=True)
        stamp = max(watermark, entries[-1].available if entries else watermark)
        append([
            Entry(identity(decision["head"], "analysis"), "ANALYSIS", "research", watermark, stamp, analysis),
            Entry(identity(decision["head"], "outcome-seal"), "SEAL", "outcomes", watermark, stamp, {
                "outcome_counts": counts, "execution_authorized": False, "evidence_mode": REPLAY,
            }),
        ], resume=True)
    if signature(source) != pinned or digest(source) != SOURCE_SHA or verify(decision_path) != decision:
        raise ValueError("Replay source or committed decisions changed")
    return {"mode": REPLAY, "classification": PREDICTIVE, "outcome_journal": verify(outcome.path),
            "counts": counts, "analysis": analysis, "elapsed_seconds": perf_counter() - started}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("snapshot", "decisions", "outcomes"):
        parser.add_argument(f"--{option}", required=True, type=Path)
    args = parser.parse_args()
    print(canonical(run(args.snapshot, args.decisions, args.outcomes)))


if __name__ == "__main__":
    main()
