"""Build the separate immutable ALISHA research database from certified data."""
from __future__ import annotations

import argparse
import json
import sqlite3
import tracemalloc
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import asdict
from datetime import UTC, datetime
from os import link
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from alisha.archive import digest, open_read_only, signature
from alisha.candles import STEP, Bar, identity
from alisha.trade_confirmation import (
    DB_SCHEMA,
    LANDMARK,
    LOCK_SHA,
    SOURCE_SHA,
    STRATEGY,
    VERSION,
    Engine,
    volatility,
)
from alisha.trade_confirmation_statistics import Anchor, PriceHistory, evaluate

BASELINE_SHA = "75a86e1b1bde8b60e001c0dd3cd4090c1c39b45eb04d763cc53dd462c869ee13"
DDL = """
CREATE TABLE manifest(document TEXT NOT NULL);
CREATE TABLE levels(id TEXT PRIMARY KEY, at INTEGER NOT NULL, payload TEXT NOT NULL);
CREATE TABLE sequences(
    id TEXT PRIMARY KEY, sweep INTEGER NOT NULL, finished INTEGER NOT NULL, status TEXT NOT NULL,
    side INTEGER NOT NULL, kind TEXT NOT NULL, session TEXT NOT NULL, volatility INTEGER NOT NULL,
    context TEXT NOT NULL, level TEXT NOT NULL REFERENCES levels(id)
);
CREATE INDEX sequence_latest ON sequences(sweep DESC,id DESC);
CREATE INDEX analogs ON sequences(side,kind,session,volatility,status,finished,id);
CREATE TABLE transitions(
    seq TEXT NOT NULL REFERENCES sequences(id), step INTEGER NOT NULL, at INTEGER NOT NULL, payload TEXT NOT NULL,
    PRIMARY KEY(seq,step)
);
CREATE TABLE windows(
    seq TEXT NOT NULL REFERENCES sequences(id), hours INTEGER NOT NULL, mature INTEGER NOT NULL, payload TEXT NOT NULL,
    PRIMARY KEY(seq,hours)
);
CREATE TABLE coverage(first INTEGER PRIMARY KEY,last INTEGER NOT NULL);
CREATE TABLE graph(
    at INTEGER NOT NULL, id TEXT NOT NULL, origin TEXT NOT NULL, target TEXT NOT NULL, kind TEXT NOT NULL,
    proof TEXT NOT NULL, PRIMARY KEY(at,id)
) WITHOUT ROWID;
CREATE TABLE comparisons(
    partition TEXT NOT NULL, name TEXT NOT NULL, hours INTEGER NOT NULL, treated TEXT NOT NULL,
    control TEXT NOT NULL, mature INTEGER NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(partition,name,hours,treated)
);
CREATE TABLE validation(mature INTEGER NOT NULL, document TEXT NOT NULL);
"""


def encode(value) -> str:
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False)


def verify_baseline(snapshot, prior, lock):
    before = {path: signature(path) for path in (snapshot, prior)}
    hashes = {path: digest(path) for path in before}
    if hashes != {snapshot: SOURCE_SHA, prior: BASELINE_SHA} or digest(lock) != LOCK_SHA:
        raise ValueError("Source, previous research, or preregistration differs from the registered checksum")
    with open_read_only(prior) as db:
        if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise ValueError("Previous research database failed integrity check")
        counts = dict(db.execute("""
            SELECT 'clusters', count(*) FROM clusters UNION ALL
            SELECT 'edges', count(*) FROM edges UNION ALL
            SELECT 'decisions', count(*) FROM decisions UNION ALL
            SELECT 'paired_outcomes', count(*) FROM paired_outcomes
        """))
        if counts["clusters"] != 25177 or counts["edges"] != 71886 or counts["paired_outcomes"] != 12687:
            raise ValueError(f"Previous research count mismatch: {counts}")
    return before, hashes, counts


class Records:
    def __init__(self, db):
        self.db = db
        self.states: Counter = Counter()
        self.criteria: Counter = Counter()
        self.transitions: Counter = Counter()
        self.terminal: Counter = Counter()
        self.levels: Counter = Counter()

    def edge(self, at, origin, target, kind, refs=()):
        uid = identity(VERSION, kind, origin, target)
        self.db.execute("INSERT OR IGNORE INTO graph VALUES(?,?,?,?,?,?)",
                        (at, uid, origin, target, kind, encode(refs)))

    def location(self, row):
        self.levels[row.kind] += 1
        self.db.execute("INSERT INTO levels VALUES(?,?,?)", (row.id, row.available, encode(asdict(row))))
        self.edge(row.available, row.extreme, row.id, "LEVEL_FORMATION", row.support)

    def candidate(self, c):
        self.db.execute("INSERT INTO sequences VALUES(?,?,?,?,?,?,?,?,?,?)", (
            c.id, c.sweep_at, c.transitions[-1].at, c.decision, c.direction, c.level.kind,
            c.context["session"], c.context["volatility"], encode(c.context), c.level.id,
        ))
        self.terminal[c.decision] += 1
        self.edge(c.sweep_at, c.id, c.level.id, "INTERACTS_WITH", c.transitions[1].ids)
        origin = c.id
        for i, step in enumerate(c.transitions):
            self.states[step.state] += 1
            self.criteria[step.rule] += 1
            self.transitions[f"{step.previous} -> {step.state}"] += 1
            node = identity(c.id, str(i))
            self.db.execute("INSERT INTO transitions VALUES(?,?,?,?)", (c.id, i, step.at, encode(asdict(step))))
            self.edge(step.at, origin, node, "SEQUENCE_TRANSITION", step.ids)
            kind = "INVALIDATION_EVIDENCE" if step.state == "INVALIDATED" else "CONFIRMATION_EVIDENCE"
            self.edge(step.at, node, step.ids[0], kind, step.ids)
            origin = node


def scan(snapshot, db, records):
    history = PriceHistory()
    engine = Engine(level=records.location, candidate=records.candidate)
    cohorts = defaultdict(list)
    capture = ""
    first, previous = None, None
    timings = Counter()
    sql = """SELECT source_timestamp,first_available_timestamp,record_id,open_text,high_text,low_text,close_text
             FROM observations WHERE instrument='XAUUSD' AND source='HISTDATA' AND price_basis='BID'
             AND timeframe='M5' ORDER BY source_timestamp"""
    with open_read_only(snapshot) as source:
        if source.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise ValueError("Source SQLite integrity check failed")
        plan = [row[-1] for row in source.execute("EXPLAIN QUERY PLAN " + sql)]
        for row in source.execute(sql):
            at = int(datetime.fromisoformat(row[0]).timestamp())
            bar = Bar(at, row[1], row[2], *(float(x) for x in row[3:]))
            if at % STEP:
                raise ValueError("Source close is off the M5 grid")
            capture = max(capture, bar.known)
            if previous is None:
                first = at
            elif at != previous + STEP:
                db.execute("INSERT INTO coverage VALUES(?,?)", (first, previous))
                first = at
            started = perf_counter()
            engine.add(bar)
            timings["feature_and_sequence_seconds"] += perf_counter() - started
            history.add(bar)
            if engine.control_ready and previous is not None and engine.atr:
                vol = volatility(engine.atr, history.closes[-2])
                if at % 900 == 0:
                    for side in (1, -1):
                        cohorts["placebo"].append(Anchor(f"P:{at}:{side}", at, side, vol))
                if at % 3600 != 0 and int(identity("RANDOM_POOL", str(at))[:8], 16) % 12 == 0:
                    for side in (1, -1):
                        cohorts["random"].append(Anchor(f"R:{at}:{side}", at, side, vol))
                for side in engine.away_sides:
                    cohorts["away"].append(Anchor(f"A:{at}:{side}", at, side, vol))
            previous = at
    if len(history.times) != 1214905:
        raise ValueError("Source observation count differs from verified v3")
    db.execute("INSERT INTO coverage VALUES(?,?)", (first, previous))
    engine.finish()
    return history, cohorts, capture, dict(engine.counts), dict(timings | engine.timings), plan


def sequence_cohorts(history, db, cohorts):
    failures = Counter()
    for uid, sweep, finish, decision, side, kind, _, vol, raw_context, _ in db.execute(
        "SELECT * FROM sequences ORDER BY sweep,id"
    ):
        steps = [json.loads(row[0]) for row in db.execute(
            "SELECT payload FROM transitions WHERE seq=? ORDER BY step", (uid,),
        )]
        if decision == "INSUFFICIENT_DATA":
            failures["insufficient_required_evidence"] += 1
            continue
        stages = {step["state"]: step for step in steps}
        stop = stages["SWEEP_OBSERVED"]["detail"]["extreme"]
        mss = stages.get("MSS_CONFIRMED")
        if mss:
            boundary = mss["detail"]["zone"]["lower" if side == 1 else "upper"]
            stop = side * max(side * boundary, side * stop)
        ctx = json.loads(raw_context)
        alignment = "ALIGNED" if ctx["H1"] == side else "COUNTERTREND" if ctx["H1"] == -side else "NEUTRAL"
        body = stages.get("DISPLACEMENT_CONFIRMED", {}).get("detail", {}).get("body_atr", 0)
        if decision == "SETUP_CONFIRMED":
            cohorts["confirm_time"].append(Anchor(uid, finish, side, vol, stop, kind, body, alignment))
            for h in (1, 3, 9):
                out = history.outcome(finish, side, stop, h)
                if out is not None:
                    db.execute("INSERT INTO windows VALUES(?,?,?,?)", (uid, h, out["mature_at"], encode(out)))
        landmark = sweep + LANDMARK
        if history.window(sweep, landmark) is None:
            failures["incomplete_landmark_observation"] += 1
            continue
        row = Anchor(uid, landmark, side, vol, stop, kind, body, alignment)
        if decision == "SETUP_CONFIRMED":
            cohorts["complete"].append(row)
            if alignment != "NEUTRAL":
                cohorts[alignment.lower()].append(row)
        else:
            cohorts["incomplete"].append(row)
            if "RECLAIM_CONFIRMED" not in stages:
                cohorts["false_reclaim"].append(row)
            if "RETRACEMENT_OBSERVED" in stages:
                cohorts["failed_defence"].append(row)
    return dict(failures)


def build(snapshot: Path, prior: Path, lock: Path, destination: Path, metrics: Path) -> dict:
    snapshot, prior, lock = (path.resolve(strict=True) for path in (snapshot, prior, lock))
    destination, metrics = destination.resolve(), metrics.resolve()
    if metrics == destination or metrics.exists():
        raise FileExistsError("Choose a new, separate metrics file")
    before, hashes, baseline_counts = verify_baseline(snapshot, prior, lock)
    started = perf_counter()
    if destination.exists():
        raise FileExistsError("Choose a new derived database path")
    with TemporaryDirectory(prefix="alisha-build-", dir=destination.parent) as staging:
        staged = Path(staging) / destination.name
        with closing(sqlite3.connect(staged)) as db, db:
            db.executescript(DDL)
            db.execute("PRAGMA foreign_keys=ON")
            records = Records(db)
            history, cohorts, capture, contacts, timings, plan = scan(snapshot, db, records)
            scan_seconds = perf_counter() - started
            exclusions = sequence_cohorts(history, db, cohorts)
            analysis_started = perf_counter()

            def save(part, label, hours, a, b, t, c):
                mature = max(t["mature_at"], c["mature_at"])
                db.execute("INSERT INTO comparisons VALUES(?,?,?,?,?,?,?)",
                           (part, label, hours, a.uid, b.uid, mature,
                            encode({"treatment": t, "control": c, "anchors": [a.at, b.at]})))
                if label == "COMPLETE_INCOMPLETE":
                    records.edge(mature, a.uid, b.uid, "HISTORICAL_ANALOG_MATCH", (part, hours, a.at, b.at))

            results = evaluate(history, cohorts, save)
            end = history.times[-1]
            hypothesis, finding = identity(STRATEGY, LOCK_SHA), identity(STRATEGY, "VALIDATION", LOCK_SHA)
            records.edge(end, finding, hypothesis, "TESTS_HYPOTHESIS", (LOCK_SHA, SOURCE_SHA))
            available = int(datetime.now(UTC).timestamp()) + 1
            db.execute("INSERT INTO validation VALUES(?,?)", (end, encode(results)))
            result = {
                "schema": DB_SCHEMA, "strategy": STRATEGY, "version": VERSION,
                "source_sha256": SOURCE_SHA, "prior_sha256": BASELINE_SHA, "lock_sha256": LOCK_SHA,
                "source_capture_latest": capture, "published": available, "first_close": history.times[0],
                "last_close": end, "candles": len(history.times), "baseline_counts": baseline_counts,
                "contact_counts": contacts, "level_counts": records.levels, "states": records.states,
                "rules": records.criteria, "transitions": records.transitions, "statuses": records.terminal,
                "landmark_exclusions": exclusions, "query_plan": plan,
            }
            db.execute("INSERT INTO manifest VALUES(?)", (encode(result),))
            if db.execute("PRAGMA foreign_key_check").fetchone() or db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise ValueError("Derived database reconciliation failed")
            counts = dict(db.execute("""
                SELECT 'levels', count(*) FROM levels UNION ALL
                SELECT 'sequences', count(*) FROM sequences UNION ALL
                SELECT 'transitions', count(*) FROM transitions UNION ALL
                SELECT 'graph', count(*) FROM graph UNION ALL
                SELECT 'comparisons', count(*) FROM comparisons UNION ALL
                SELECT 'windows', count(*) FROM windows
            """))
        if any(signature(path) != sig or digest(path) != hashes[path] for path, sig in before.items()):
            raise ValueError("An immutable baseline changed during analysis")
        peak = tracemalloc.get_traced_memory()[1] if tracemalloc.is_tracing() else None
        report = result | {"statistics": results, "counts": counts, "derived_sha256": digest(staged),
                           "timings": timings | {"scan_seconds": scan_seconds,
                                                 "analysis_verification_seconds": perf_counter() - analysis_started},
                           "python_traced_peak_bytes": peak}
        with metrics.open("x", encoding="utf-8") as stream:
            try:
                stream.write(encode(report) + "\n")
                stream.flush()
                link(staged, destination)
            except BaseException:
                stream.close()
                metrics.unlink(missing_ok=True)
                raise
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("snapshot", "prior", "lock", "destination", "metrics"):
        parser.add_argument(f"--{name}", required=True, type=Path)
    parser.add_argument("--trace-memory", action="store_true")
    args = parser.parse_args()
    if args.trace_memory:
        tracemalloc.start()
    report = build(args.snapshot, args.prior, args.lock, args.destination, args.metrics)
    print(encode({key: report[key] for key in ("counts", "statuses", "derived_sha256", "timings")}))


if __name__ == "__main__":
    main()
