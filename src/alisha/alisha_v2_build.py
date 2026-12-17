"""Offline build of a separately versioned ALISHA V2 research catalog."""
from __future__ import annotations

import argparse
import json
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import asdict
from datetime import UTC, datetime
from hashlib import sha256
from os import link
from pathlib import Path
from stat import S_IREAD
from tempfile import TemporaryDirectory
from time import perf_counter

from alisha.alisha_v2 import (
    DB_SCHEMA,
    LOCK_SHA,
    PREDICTIVE,
    RESEARCH,
    VARIANTS,
    VERSION,
    A,
    Replay,
    directional_stratum,
    false_reclaim,
)
from alisha.alisha_v2_statistics import HORIZONS, Funnel, StudyPrices, evaluate
from alisha.archive import digest, open_read_only, signature
from alisha.candles import STEP, Bar, identity
from alisha.trade_confirmation import LANDMARK, SOURCE_SHA
from alisha.trade_confirmation_build import BASELINE_SHA, encode
from alisha.trade_confirmation_statistics import Anchor

V1_SHA = "667e2f0ee68f2bd272447252d99755bd8e20ded1b68ef9107b44f8950a95e493"
V1_EXECUTABLE = "75397fee62b45633d579ce6b9733ea3893ce09b5"
V1_DOCUMENTATION = "0bec51c900beeb5ecb0433f281b1a78a6d6e3d4f"
V1_CLASSIFICATION = "RAGNATELA_TRADE_CONFIRMATION_INTELLIGENCE_V1_PASS"
DDL = """
CREATE TABLE manifest(document TEXT NOT NULL);
CREATE TABLE levels(id TEXT PRIMARY KEY, at INTEGER NOT NULL, payload TEXT NOT NULL);
CREATE TABLE h4_proofs(id TEXT PRIMARY KEY, payload TEXT NOT NULL);
CREATE TABLE context(sweep INTEGER PRIMARY KEY, payload TEXT NOT NULL, direction INTEGER NOT NULL,
    h4_proof TEXT NOT NULL REFERENCES h4_proofs(id));
CREATE TABLE sequences(id TEXT PRIMARY KEY, variant TEXT NOT NULL, sweep INTEGER NOT NULL REFERENCES context(sweep),
    finished INTEGER NOT NULL, status TEXT NOT NULL, side INTEGER NOT NULL, kind TEXT NOT NULL,
    session TEXT NOT NULL, volatility INTEGER NOT NULL, level TEXT NOT NULL REFERENCES levels(id));
CREATE INDEX latest ON sequences(variant,sweep DESC,id DESC);
CREATE INDEX trait ON sequences(variant,status,side,kind,session,volatility,finished,id);
CREATE TABLE transitions(seq TEXT NOT NULL REFERENCES sequences(id), step INTEGER NOT NULL, at INTEGER NOT NULL,
    payload TEXT NOT NULL, PRIMARY KEY(seq,step)) WITHOUT ROWID;
CREATE TABLE coverage(first INTEGER PRIMARY KEY,last INTEGER NOT NULL);
CREATE TABLE windows(seq TEXT NOT NULL REFERENCES sequences(id), hours INTEGER NOT NULL, mature INTEGER NOT NULL,
    payload TEXT NOT NULL, PRIMARY KEY(seq,hours)) WITHOUT ROWID;
CREATE TABLE comparisons(variant TEXT NOT NULL, partition TEXT NOT NULL, contrast TEXT NOT NULL,
    hours INTEGER NOT NULL, treated TEXT NOT NULL REFERENCES sequences(id), control TEXT NOT NULL,
    mature INTEGER NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(variant,partition,contrast,hours,treated));
CREATE TABLE findings(variant TEXT PRIMARY KEY, mature INTEGER NOT NULL, payload TEXT NOT NULL);
CREATE TABLE graph(at INTEGER NOT NULL, id TEXT NOT NULL, variant TEXT NOT NULL, origin TEXT NOT NULL,
    target TEXT NOT NULL, kind TEXT NOT NULL, proof TEXT NOT NULL, PRIMARY KEY(at,id)) WITHOUT ROWID;
CREATE INDEX graph_variant ON graph(variant,at,id);
"""
CANDLES = """SELECT source_timestamp,first_available_timestamp,record_id,open_text,high_text,low_text,close_text
FROM observations WHERE instrument='XAUUSD' AND source='HISTDATA' AND price_basis='BID'
AND timeframe='M5' ORDER BY source_timestamp"""


def verify_inputs(snapshot, prior, v1, lock):
    inputs = {snapshot: SOURCE_SHA, prior: BASELINE_SHA, v1: V1_SHA}
    before = {path: signature(path) for path in inputs}
    if (any(digest(path) != expected for path, expected in inputs.items())
            or sha256(lock.read_bytes().replace(b"\r\n", b"\n")).hexdigest() != LOCK_SHA):
        raise ValueError("Historical input or V2 preregistration fingerprint differs")
    with open_read_only(prior) as db:
        counts = {table: db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                  for table in ("clusters", "edges")}
    if counts != {"clusters": 25177, "edges": 71886}:
        raise ValueError("Gold Intelligence V1 counts differ")
    with open_read_only(v1) as db:
        m = json.loads(db.execute("SELECT document FROM manifest").fetchone()[0])
        study = json.loads(db.execute("SELECT document FROM validation").fetchone()[0])
        primary = study["contrasts"]["COMPLETE_INCOMPLETE"]["HOLDOUT"]["1"]
        if (m["candles"], m["statuses"]["SETUP_CONFIRMED"], primary["paired"]["n"], study["edge_status"]) != (
            1214905, 33, 2, "NO_PREDICTIVE_EDGE_ESTABLISHED",
        ):
            raise ValueError("Frozen V1 research evidence differs")
        deviations = [dict(row) for row in db.execute("""
            SELECT c.partition,c.control,json_extract(t.payload,'$.rule') AS reason
            FROM comparisons c JOIN sequences s ON c.control=s.id
            JOIN transitions t ON t.seq=s.id AND t.at=s.finished
            WHERE c.name='COMPLETE_FALSE_RECLAIM' AND c.hours=1
            AND json_extract(t.payload,'$.state')=s.status
            ORDER BY c.partition,c.control
        """)]
    return inputs, before, {"prior_counts": counts, "v1_classification": V1_CLASSIFICATION,
                            "v1_predictive_status": study["edge_status"], "v1_counts": m["states"],
                            "v1_primary_pairs": primary["paired"]["n"], "v1_false_reclaim_controls": deviations}


def reproduce_v1(db, v1):
    statements = {
        "levels": ("SELECT * FROM levels ORDER BY id", "SELECT * FROM levels ORDER BY id"),
        "sequences": ("""SELECT s.id,s.sweep,s.finished,s.status,s.side,s.kind,s.session,
                         s.volatility,c.payload,s.level FROM sequences s JOIN context c ON c.sweep=s.sweep
                         WHERE s.variant='ALISHA_V2_A' ORDER BY s.id""", "SELECT * FROM sequences ORDER BY id"),
        "transitions": ("""SELECT t.* FROM transitions t JOIN sequences s ON s.id=t.seq
                           WHERE s.variant='ALISHA_V2_A' ORDER BY t.seq,t.step""",
                        "SELECT * FROM transitions ORDER BY seq,step"),
        "coverage": ("SELECT * FROM coverage ORDER BY first", "SELECT * FROM coverage ORDER BY first"),
    }
    counts = {}
    with open_read_only(v1) as original:
        for name, (replay, frozen) in statements.items():
            count = 0
            for actual, expected in zip(db.execute(replay), original.execute(frozen), strict=True):
                if tuple(actual) != tuple(expected):
                    raise ValueError(f"V1 replay differs in {name} at {expected[0]}")
                count += 1
            counts[name] = count
    return counts


class ResearchRecords:
    def __init__(self, db, prices):
        self.db, self.prices = db, prices
        self.seen_context = set()
        self.status = {name: Counter() for name in VARIANTS}
        self.exclusions = {name: Counter() for name in VARIANTS}
        self.cohorts = {name: defaultdict(list) for name in VARIANTS}
        self.overlay = {}
        self.funnel = Funnel()
        self.alignment = Counter()

    def edge(self, at, variant, origin, target, kind, proof):
        uid = identity(VERSION, variant, kind, origin, target)
        self.db.execute("INSERT OR IGNORE INTO graph VALUES(?,?,?,?,?,?,?)",
                        (at, uid, variant, origin, target, kind, encode(proof)))

    def level(self, row):
        self.db.execute("INSERT INTO levels VALUES(?,?,?)", (row.id, row.available, encode(asdict(row))))

    def h4(self, uid, evidence):
        self.db.execute("INSERT OR IGNORE INTO h4_proofs VALUES(?,?)", (uid, encode(evidence)))

    def candidate(self, variant, uid, row):
        ctx, final = row.context, row.transitions[-1]
        self.status[variant][row.decision] += 1
        if row.sweep_at not in self.seen_context:
            original = {key: value for key, value in ctx.items() if not key.startswith("H4_structure")}
            self.db.execute("INSERT INTO context VALUES(?,?,?,?)", (
                row.sweep_at, encode(original), ctx["H4_structure"], ctx["H4_structure_proof"],
            ))
            self.seen_context.add(row.sweep_at)
        self.db.execute("INSERT INTO sequences VALUES(?,?,?,?,?,?,?,?,?,?)", (
            uid, variant, row.sweep_at, final.at, row.decision, row.direction, row.level.kind,
            ctx["session"], ctx["volatility"], row.level.id,
        ))
        self.edge(row.sweep_at, variant, uid, row.level.id, "INTERACTS_WITH", [row.level.extreme])
        self.edge(row.sweep_at, variant, uid, variant, "DETECTED_BY", [LOCK_SHA])
        for i, step in enumerate(row.transitions):
            self.db.execute("INSERT INTO transitions VALUES(?,?,?,?)", (uid, i, step.at, encode(asdict(step))))
            event = identity(VERSION, uid, str(i))
            self.edge(step.at, variant, uid, event, "SEQUENCE_EVENT", [uid, i, step.state])
            self.edge(step.at, variant, event, step.ids[0], "CITES_OBSERVATIONS", [uid, i])
        if variant == A:
            self.funnel.add(row)
            overlay = directional_stratum(row.direction, ctx["H1"], ctx["H4_structure"])
            self.alignment[(overlay, row.decision)] += 1

    def enroll(self):
        """Price arrays are complete before any outcome or forward-coverage calculation."""
        for row in self.db.execute("""
            SELECT s.*,c.direction,c.payload FROM sequences s JOIN context c ON c.sweep=s.sweep
            ORDER BY s.variant,s.sweep,s.id
        """):
            (uid, variant, sweep, finish, decision, side, kind, _, vol, _, h4, context) = row
            if decision in ("INSUFFICIENT_DATA", "WAIT"):
                self.exclusions[variant][decision] += 1
                continue
            steps = {item["state"]: item for (raw,) in self.db.execute(
                "SELECT payload FROM transitions WHERE seq=? ORDER BY step", (uid,),
            ) if (item := json.loads(raw))}
            stop = steps["SWEEP_OBSERVED"]["detail"]["extreme"]
            mss = steps.get("MSS_CONFIRMED")
            zone = mss["detail"].get("zone") if mss else None
            if zone is not None:
                stop = side * max(side * stop, side * zone["lower" if side == 1 else "upper"])
            h1 = json.loads(context)["H1"]
            alignment = "ALIGNED" if h1 == side else "COUNTERTREND" if h1 else "UNRESOLVED"
            self.overlay[uid] = directional_stratum(side, h1, h4)
            landmark = sweep + LANDMARK
            pools = self.cohorts[variant]
            if decision == "SETUP_CONFIRMED":
                pools["confirmation"].append(Anchor(uid, finish, side, vol, stop, kind, alignment=alignment))
                for hours in HORIZONS:
                    mark = self.prices.outcome(finish, side, stop, hours)
                    if mark is not None:
                        self.db.execute("INSERT INTO windows VALUES(?,?,?,?)", (
                            uid, hours, mark["mature_at"], encode(mark | {
                                "execution_next_open_bps": self.prices.execution_mark(finish, side, hours),
                            }),
                        ))
            if finish > landmark or self.prices.window(sweep, landmark) is None:
                self.exclusions[variant]["LANDMARK_COVERAGE"] += 1
                continue
            anchor = Anchor(uid, landmark, side, vol, stop, kind, alignment=alignment)
            if decision == "SETUP_CONFIRMED":
                pools["complete"].append(anchor)
            else:
                pools["incomplete"].append(anchor)
                if false_reclaim(decision, steps[decision]["rule"], "RECLAIM_CONFIRMED" in steps):
                    pools["false_reclaim"].append(anchor)

    def save(self, variant, part, name, hours, a, b, treatment, control):
        mature = max(treatment["mature_at"], control["mature_at"])
        self.db.execute("INSERT INTO comparisons VALUES(?,?,?,?,?,?,?,?)", (
            variant, part, name, hours, a.uid, b.uid, mature,
            encode({"treatment": treatment, "control": control, "anchors": [a.at, b.at]}),
        ))
        comparison = identity(VERSION, variant, part, name, str(hours), a.uid, b.uid)
        self.edge(mature, variant, variant, comparison, "COMPARED_WITH", [a.uid, b.uid, part, name, hours])


def scan(snapshot, db, records, prices):
    replay = Replay(records.level, records.candidate, records.h4)
    last, first, capture = None, None, ""
    with open_read_only(snapshot) as source:
        if source.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise ValueError("Historical snapshot SQLite integrity failed")
        for ts, known, uid, open_, high, low, close in source.execute(CANDLES):
            at = int(datetime.fromisoformat(ts).timestamp())
            if last is None or last + STEP != at:
                if last is not None:
                    db.execute("INSERT INTO coverage VALUES(?,?)", (first, last))
                first = at
            bar = Bar(at, known, uid, float(open_), float(high), float(low), float(close))
            prices.add(bar)
            replay.add(bar)
            vol = replay.placebo_volatility
            if vol is not None:
                for variant in VARIANTS:
                    if not replay.active_by_variant[variant] and replay.latest_sweeps[variant] < at - LANDMARK:
                        records.cohorts[variant]["placebo"].extend(
                            Anchor(f"P:{at}:{side}", at, side, vol) for side in (1, -1)
                        )
            last, capture = at, max(known, capture)
    if len(prices.times) != 1214905:
        raise ValueError("Unexpected historical candle count")
    db.execute("INSERT INTO coverage VALUES(?,?)", (first, last))
    replay.finish()
    return capture, {name: dict(counts) for name, counts in replay.interactions.items()}


def build(snapshot: Path, prior: Path, v1: Path, lock: Path, destination: Path, metrics: Path):
    snapshot, prior, v1, lock = (path.resolve(strict=True) for path in (snapshot, prior, v1, lock))
    destination, metrics = destination.resolve(), metrics.resolve()
    if destination == metrics or destination.exists() or metrics.exists():
        raise FileExistsError("Choose new separate V2 catalog and metrics files")
    expected, before, baseline = verify_inputs(snapshot, prior, v1, lock)
    print("INPUTS_VERIFIED", flush=True)
    with TemporaryDirectory(prefix="alisha-v2-", dir=destination.parent) as directory:
        staged = Path(directory) / destination.name
        with closing(sqlite3.connect(staged)) as db, db:
            db.executescript(DDL)
            db.execute("PRAGMA foreign_keys=ON")
            prices = StudyPrices()
            records = ResearchRecords(db, prices)
            start = perf_counter()
            captured, contact_counts = scan(snapshot, db, records, prices)
            scan_seconds = perf_counter() - start
            print(f"STRUCTURAL_SCAN_COMPLETE {scan_seconds:.3f}s", flush=True)
            start = perf_counter()
            reproduction = reproduce_v1(db, v1)
            print("V1_EXACT_REPLAY " + encode(reproduction), flush=True)
            records.enroll()
            study = evaluate(prices, records.cohorts, records.overlay, records.save)
            mature = prices.times[-1]
            for variant in VARIANTS:
                finding = identity(VERSION, variant, "STUDY")
                stored = {"exploratory": study["variants"][variant], "predictive_status": PREDICTIVE,
                          "historical_classification": RESEARCH, "independent_pairs": 0}
                db.execute("INSERT INTO findings VALUES(?,?,?)", (variant, mature, encode(stored)))
                records.edge(prices.times[0], variant, variant, LOCK_SHA, "DEFINED_BY", [LOCK_SHA])
                records.edge(mature, variant, variant, finding, "EVALUATED_BY", [SOURCE_SHA, LOCK_SHA])
                records.edge(mature, variant, finding, PREDICTIVE, "CLASSIFIED_AS", [SOURCE_SHA])
            counts = {table: db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] for table in (
                "levels", "sequences", "transitions", "coverage", "windows", "comparisons", "findings", "graph",
            )}
            if db.execute("PRAGMA foreign_key_check").fetchone() or db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise ValueError("Derived SQLite integrity failed")
            metadata = {"schema": DB_SCHEMA, "version": VERSION, "source_sha256": SOURCE_SHA,
                        "lock_sha256": LOCK_SHA, "v1_sha256": V1_SHA, "candle_count": len(prices.times),
                        "variants": VARIANTS, "counts": counts, "first_close": prices.times[0],
                        "last_close": mature, "source_capture_latest": captured,
                        "published": int(datetime.now(UTC).timestamp()) + 1, "reproduction": reproduction}
            db.execute("INSERT INTO manifest VALUES(?)", (encode(metadata),))
        if any(signature(path) != before[path] or digest(path) != expected[path] for path in expected):
            raise ValueError("An immutable input changed during the build")
        report = metadata | {"baseline": baseline, "funnel": records.funnel.result(),
                             "v2_e": {f"{group}/{status}": n for (group, status), n in records.alignment.items()},
                             "statuses": records.status, "contact_counts": contact_counts,
                             "exclusions": records.exclusions, "study": study,
                             "scan_seconds": scan_seconds, "evaluation_and_verification_seconds": perf_counter() - start,
                             "catalog_sha256": digest(staged), "catalog_bytes": staged.stat().st_size}
        with metrics.open("x", encoding="utf-8") as receipt:
            try:
                receipt.write(encode(report) + "\n")
                receipt.flush()
                link(staged, destination)
            except BaseException:
                receipt.close()
                metrics.unlink(missing_ok=True)
                raise
    destination.chmod(S_IREAD)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("snapshot", "prior", "v1", "lock", "destination", "metrics"):
        parser.add_argument(f"--{option}", type=Path, required=True)
    args = parser.parse_args()
    result = build(args.snapshot, args.prior, args.v1, args.lock, args.destination, args.metrics)
    print(encode({key: result[key] for key in ("counts", "statuses", "catalog_sha256", "catalog_bytes")}))


if __name__ == "__main__":
    main()
