"""ALISHA V2 contracts and read paths with no historical or provider dependencies."""
from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from alisha.alisha_v2 import (
    DB_SCHEMA,
    FVG,
    LOCK_SHA,
    PIVOT,
    PREDICTIVE,
    SCHEMA,
    VARIANTS,
    VERSION,
    A,
    B,
    Replay,
    Variant,
    directional_stratum,
    false_reclaim,
    fvg_at_mss,
)
from alisha.alisha_v2_build import DDL, V1_SHA, ResearchRecords
from alisha.alisha_v2_catalog import AlishaResearch
from alisha.alisha_v2_statistics import HYPOTHESES, StudyPrices, eligible, evaluate, power_bound
from alisha.candles import Bar
from alisha.trade_confirmation import RULES, SOURCE_SHA, STAGES, Candidate, Candle, Engine, Location, Pivot
from alisha.trade_confirmation_build import encode
from alisha.trade_confirmation_statistics import Anchor

AT = 1704110400


def bar(at, o=99, h=100, low=98, c=99):
    return Bar(at, "2026-12-16T00:00:00Z", f"{at:064x}", o, h, low, c)


def make_candidate():
    level = Location("level", "DAY", -1, AT - 86400, AT - 300, AT + 86400, 99, bar(AT - 86400).id, {})
    ctx = {"H4": 1, "H1": 1, "H1_pivots": [], "H4_observations": [], "atr_observations": [],
           "volatility": 0, "session": "US"}
    pivot = Pivot(AT - 1800, AT - 900, 100.4, (bar(AT - 1800).id,))
    candidate = Candidate("candidate", level, AT, 98.7, 1.0, ctx, pivot, pivot, RULES)
    sweep = bar(AT, 99.2, 99.3, 98.7, 99.1)
    candidate.transition(sweep, "LEVEL_ELIGIBLE", "FINALIZED_LOCATION")
    candidate.transition(sweep, "SWEEP_OBSERVED", "OBSERVED_LEVEL_PENETRATION", {"extreme": 98.7})
    return candidate, sweep


def test_v1_replay_shares_causal_features_without_changing_v1():
    v1_levels, a_levels = [], []
    v1, replay = Engine(level=v1_levels.append), Replay(a_levels.append, lambda *_: None)
    for i in range(1, 150):
        if i == 100:
            continue
        candle = bar(AT + i * 300)
        v1.add(candle)
        replay.add(candle)
        assert replay.ready == v1.ready
        assert replay.atr == v1.atr
        assert replay.atr_ids == v1.atr_ids
        assert all(replay.frames[w].recent == v1.frames[w].recent for w in v1.frames)
    assert a_levels == v1_levels
    assert Variant(A).rules is RULES


def test_v1_false_reclaim_defect_and_v2_correction():
    # V1 applies this no-reclaim predicate after admitting an incomplete, observed sequence.
    original_steps = {"SWEEP_OBSERVED", "INVALIDATED"}
    assert "RECLAIM_CONFIRMED" not in original_steps
    assert not false_reclaim("INVALIDATED", "PRE_SWEEP_STRUCTURE_ALREADY_BROKEN", False)
    assert false_reclaim("INVALIDATED", "ACCEPTED_BREAKOUT", False)
    assert false_reclaim("EXPIRED", "RECLAIM_DEADLINE", False)
    assert not false_reclaim("EXPIRED", "DISPLACEMENT_DEADLINE", True)
    assert not false_reclaim("INSUFFICIENT_DATA", "REQUIRED_CANDLE_MISSING", False)


def displaced(name, h1=1):
    strategy = Variant(name)
    c, sweep = make_candidate()
    c.rules = strategy.rules
    c.context["H1"] = h1
    c.transition(sweep, "RECLAIM_CONFIRMED", "CLOSE_INSIDE_LEVEL")
    c.transition(bar(AT + 300), "DISPLACEMENT_CONFIRMED", "DIRECTIONAL_DISPLACEMENT")
    c.zone = (99.2, 99.45)
    return strategy, c


def test_h1_aligned_variant_requires_fresh_m15_break_and_never_skips_retest():
    strategy, c = displaced(B)
    previous = bar(AT + 1500, c=100.5)
    crossing = bar(AT + 1800, h=101, c=100.7)
    previous_m15 = Candle.aggregate((bar(AT + 900, c=100.3),))
    latest_m15 = Candle.aggregate((crossing,))
    engine = SimpleNamespace(ready=True, frames={900: SimpleNamespace(recent=[previous_m15, latest_m15])})
    strategy.advance(c, crossing, previous, engine)
    assert c.stage == "MSS_CONFIRMED"
    assert set(c.crossed) == {"M15"}
    assert c.decision == "WAIT"
    assert c.transitions[-1].detail["zone"]["available_at"] == crossing.at

    _, countertrend = displaced(B, h1=-1)
    strategy.advance(countertrend, crossing, previous, engine)
    assert countertrend.stage == "DISPLACEMENT_CONFIRMED"
    assert Variant("ALISHA_V2_D").rules.reclaim_bars == 4
    assert Variant("ALISHA_V2_D").rules.displacement_bars == 8
    assert directional_stratum(1, -1, 1) == "H1_COUNTERTREND_H4_AGREES"
    assert directional_stratum(1, 0, 1) == "UNRESOLVED"


def test_zone_geometry_requires_completed_candles_and_uses_first_later_retest():
    first = bar(AT, h=100)
    middle = bar(AT + 300, h=101)
    third = bar(AT + 600, h=102, low=100.5)
    assert fvg_at_mss([first, middle, third], middle.at, 1, middle.at) == (None, ())
    assert fvg_at_mss([first, middle, third], middle.at, 1, third.at)[0] == (100, 100.5)
    assert fvg_at_mss([first, middle, third], middle.at, -1, third.at)[0] is None
    strategy, candidate = displaced(FVG)
    candidate.transition(third, "MSS_CONFIRMED", "DUAL_TIMEFRAME_CLOSE_BREAK")
    strategy._select_zone(candidate, third, [first, middle, third], middle.at)
    assert candidate.zone == (100, 100.5)
    assert candidate.retest is None
    first_return = bar(AT + 900, o=100.8, h=101, low=100.5, c=100.7)
    strategy.advance(candidate, first_return, third, SimpleNamespace(ready=True))
    assert candidate.stage == "RETRACEMENT_OBSERVED"
    assert candidate.retest.at == AT + 900

    strategy, candidate = displaced(PIVOT)
    candidate.crossed["M15"] = {"ids": (middle.id,)}
    candidate.transition(third, "MSS_CONFIRMED", "DUAL_TIMEFRAME_CLOSE_BREAK")
    strategy._select_zone(candidate, third, [first, middle, third], middle.at)
    assert candidate.zone == (candidate.m15.price, candidate.m15.price)


def test_landmark_windows_execution_price_split_and_full_multiplicity():
    prices = StudyPrices()
    for i in range(109):
        prices.add(bar(AT + i * 300, o=101 if i == 1 else 99, h=104, low=98, c=102 if i == 12 else 100))
    row = Anchor("example", AT, 1, 0)
    assert eligible(prices, row, AT - 86400, AT + 86400 + 32401)
    assert not eligible(prices, row, AT - 86399, AT + 86400 + 32401)
    assert prices.outcome(AT, 1, 98, 1)["return_bps"] == pytest.approx(200)
    assert prices.execution_mark(AT, 1, 1) == pytest.approx((102 / 101 - 1) * 10000)
    study = evaluate(prices, {name: {} for name in VARIANTS}, {}, lambda *_: None)
    assert study["holm_family_size"] == HYPOTHESES == 60
    assert study["predictive_status"] == PREDICTIVE
    stat = study["variants"][A]["PREVIOUSLY_INSPECTED_EVALUATION"]["contrasts"]["COMPLETE_INCOMPLETE"]["1"]["paired"]
    assert stat["ci95"] is None and stat["holm_p"] is None and not stat["inference_floor_met"]
    assert power_bound([1.0], 1) is None
    assert power_bound([1.0, 2.0], 2)["mde_80_bps"] > 0


@pytest.fixture
def v2_catalog(tmp_path, monkeypatch):
    path, snapshot = tmp_path / "fixture.sqlite3", tmp_path / "source.sqlite3"
    snapshot.touch()
    candidate, _ = make_candidate()
    for stage, seconds in zip(STAGES[2:], (0, 300, 1800, 2100, 2700, 2700), strict=True):
        candidate.transition(bar(AT + seconds), stage, "FIXTURE_" + stage)
    uid, level_uid = "2" * 64, "3" * 64
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript(DDL)
        records = ResearchRecords(db, StudyPrices())
        level = asdict(candidate.level) | {"id": level_uid}
        db.execute("INSERT INTO levels VALUES(?,?,?)", (level_uid, level["available"], encode(level)))
        records.h4("proof", [])
        db.execute("INSERT INTO context VALUES(?,?,?,?)", (AT, encode(candidate.context), 0, "proof"))
        db.execute("INSERT INTO sequences VALUES(?,?,?,?,?,?,?,?,?,?)",
                   (uid, A, AT, AT + 2700, "SETUP_CONFIRMED", 1, "DAY", "US", 0, level_uid))
        db.executemany("INSERT INTO transitions VALUES(?,?,?,?)", (
            (uid, i, step.at, encode(asdict(step))) for i, step in enumerate(candidate.transitions)
        ))
        db.execute("INSERT INTO coverage VALUES(?,?)", (AT - 86400, AT + 3600))
        db.execute("INSERT INTO manifest VALUES(?)", (encode({
            "schema": DB_SCHEMA, "source_sha256": SOURCE_SHA, "version": VERSION, "lock_sha256": LOCK_SHA,
            "v1_sha256": V1_SHA, "last_close": AT + 3600, "published": AT + 7200,
        }),))
        records.edge(AT, A, uid, level_uid, "INTERACTS_WITH", [level["extreme"]])
    monkeypatch.setattr("alisha.alisha_v2_catalog.digest", lambda _: SOURCE_SHA)
    return AlishaResearch(path, snapshot=snapshot), uid


def utc(t):
    return datetime.fromtimestamp(t, UTC)


def test_packet_schema_compatibility_cutoffs_and_terminal(v2_catalog):
    catalog, uid = v2_catalog
    before = catalog.packet(known_at=utc(AT + 7000), valid_at=utc(AT + 2700), uid=uid)
    assert before["sequence_id"] is None and before["status"] == "INSUFFICIENT_DATA"
    wait = catalog.packet(known_at=utc(AT + 7200), valid_at=utc(AT + 2100), uid=uid)
    assert wait["status"] == "WAIT" and wait["evidence"]["DEFENCE_CONFIRMED"] is None
    confirmed = catalog.packet(known_at=utc(AT + 7200), valid_at=utc(AT + 2700), uid=uid)
    assert confirmed["schema"] == SCHEMA and confirmed["structural_status"] == "STRUCTURALLY_CONFIRMED"
    assert confirmed["stage"] == STAGES[-1] and all(confirmed["evidence"].values())
    assert not confirmed["execution_authorized"]
    root = Path(__file__).resolve().parents[1] / "docs"
    v2_schema = json.loads((root / "alisha_v2/packet.schema.json").read_text(encoding="utf-8"))
    v1_schema = json.loads((root / "trade_confirmation_v1/packet.schema.json").read_text(encoding="utf-8"))
    assert not set(v2_schema["required"]) - confirmed.keys()
    assert v1_schema["properties"]["schema"]["const"] == "RAGNATELA_TRADE_CONFIRMATION_PACKET_V1"
