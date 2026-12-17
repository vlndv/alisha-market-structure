"""ALISHA causal rules and retrospective access, exercised on synthetic evidence."""
from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from alisha.candles import Bar
from alisha.trade_confirmation import (
    LOCK_SHA,
    RULES,
    SOURCE_SHA,
    STAGES,
    STRATEGY,
    VERSION,
    Alisha,
    Candidate,
    Candle,
    Engine,
    LevelCalendar,
    Location,
    Pivot,
    Structure,
)
from alisha.trade_confirmation_build import DB_SCHEMA, DDL, Records, encode
from alisha.trade_confirmation_catalog import ConfirmationCatalog
from alisha.trade_confirmation_statistics import Anchor, PriceHistory, holm, match, paired_summary

AT = 1704110400


def bar(at, o=99, h=100, low=98, c=99):
    return Bar(at, "2026-12-16T00:00:00Z", f"{at:064x}", o, h, low, c)


def test_aggregation_and_delayed_swing():
    engine = Engine()
    for i in range(1, 49):
        engine.add(bar(AT + i * 300))
        if i < 48:
            assert not engine.frames[14400].recent
    aggregate = engine.frames[14400].recent[-1]
    assert (aggregate.at, len(aggregate.ids)) == (AT + 14400, 48)

    gaps = Engine()
    for i in range(1, 49):
        if i != 3:
            gaps.add(bar(AT + i * 300))
        if i == 6:
            assert [item.at for item in gaps.frames[900].recent] == [AT + 1800]
    assert not gaps.frames[14400].recent

    warmup = Engine()
    warmup.add(bar(AT))
    for i in range(2, 17):
        warmup.add(bar(AT + i * 300))
        assert warmup.atr is None
    warmup.add(bar(AT + 17 * 300))
    assert warmup.atr is not None and len(warmup.atr_ids) == 15

    swings = Structure(300)
    for n, h in enumerate((2, 3, 6, 4, 3)):
        candle = Candle.aggregate((bar(AT + n * 300, 1, h, 0.5, 1.5),))
        swings.add(candle)
    assert swings.prior(1, AT + 900, 7200) is None
    pivot = swings.prior(1, AT + 1200, 7200)
    assert (pivot.at, pivot.available, pivot.price, len(pivot.ids)) == (AT + 600, AT + 1200, 6, 5)


def test_asia_level_finalization_and_gap():
    start = AT // 86400 * 86400
    complete, gap = LevelCalendar(), LevelCalendar()
    for i in range(1, 73):
        row = bar(start + i * 300)
        levels = complete.add(row)
        if i != 20:
            assert not gap.add(row)
        assert bool(levels) == (i == 72)
    assert {level.kind for level in levels} == {"ASIA"}
    assert levels[0].available == start + 21600
    assert levels[0].support["count"] == 72


def make_candidate(at=AT):
    start = at - 86400
    loc = Location("level", "DAY", -1, start, at - 300, at + 86400, 99, bar(start).id, {})
    ctx = {"H4": 1, "H1": -1, "H1_pivots": [], "H4_observations": [], "atr_observations": [],
           "volatility": 0, "session": "US"}
    pivots = Pivot(at - 1800, at - 900, 100.4, (bar(at - 1800).id,))
    candidate = Candidate("candidate", loc, at, 98.7, 1.0, ctx, pivots, pivots, RULES)
    sweep = bar(at, 99.2, 99.3, 98.7, 99.1)
    candidate.transition(sweep, "LEVEL_ELIGIBLE", "FINALIZED_LOCATION")
    candidate.transition(sweep, "SWEEP_OBSERVED", "OBSERVED_LEVEL_PENETRATION", {"extreme": 98.7})
    return candidate, sweep


def synthetic_sequence():
    strategy = Alisha()
    c, sweep = make_candidate()
    engine = SimpleNamespace(atr=1.0, ready=True, atr_ids=(bar(AT - 300).id,), bars=[],
                             frames={900: SimpleNamespace(recent=[])})
    prior = bar(AT - 300)
    group = [
        sweep, bar(AT + 300, 99.2, 100.4, 99.1, 100.2), bar(AT + 600, 100.2, 100.5, 100.1, 100.3),
        bar(AT + 900, 100.3, 100.8, 100.2, 100.7), bar(AT + 1200, 100.6, 100.8, 100.5, 100.6),
        bar(AT + 1500, 100.6, 100.7, 100.5, 100.6), bar(AT + 1800, 100.3, 100.85, 99.3, 100.75),
        bar(AT + 2100, 100.75, 101, 100.6, 100.9), bar(AT + 2400, 100.9, 101.1, 100.7, 101),
        bar(AT + 2700, 101, 101.2, 100.8, 101.1),
    ]
    # Move the first zone intersection to a candle after the M15 close.
    group[6] = bar(AT + 1800, 100.6, 100.85, 100.55, 100.75)
    group[7] = bar(AT + 2100, 100.6, 100.75, 99.3, 100.55)
    for row in group:
        engine.bars.append(row)
        if row.at == AT + 1800:
            m15_prior = Candle(AT + 900, 99.7, 100.45, 99.4, 100.3, (bar(AT + 900).id,))
            engine.frames[900].recent = [m15_prior, Candle.aggregate(group[4:7])]
        strategy.advance(c, row, prior, engine)
        prior = row
    return c


def test_all_mandatory_steps_in_order_and_first_retracement():
    c = synthetic_sequence()
    assert [row.state for row in c.transitions] == list(STAGES)
    by_state = {step.state: step for step in c.transitions}
    assert by_state["MSS_CONFIRMED"].detail["M5"]["at"] == AT + 900
    assert by_state["MSS_CONFIRMED"].detail["M15"]["at"] == AT + 1800
    assert by_state["RETRACEMENT_OBSERVED"].at == AT + 2100
    assert by_state["DEFENCE_CONFIRMED"].at == AT + 2700
    assert c.decision == "SETUP_CONFIRMED"


def test_no_skips_missing_data_acceptance_and_expiration():
    c, sweep = make_candidate()
    with pytest.raises(ValueError, match="Ineligible"):
        c.transition(sweep, "SETUP_CONFIRMED", "INVALID_TEST")
    Alisha().advance(c, bar(AT + 600), sweep, SimpleNamespace(ready=True))
    assert c.decision == "INSUFFICIENT_DATA"
    c, sweep = make_candidate()
    c.outside_count = 1
    Alisha().advance(c, bar(AT + 300, 99, 99.1, 98.5, 98.8), sweep, SimpleNamespace(ready=True))
    assert c.decision == "INVALIDATED"
    c, sweep = make_candidate()
    for i in range(1, 4):
        Alisha().advance(c, bar(AT + i * 300), bar(AT + (i - 1) * 300), SimpleNamespace(ready=True))
    assert c.decision == "EXPIRED"


def test_controls_outcome_boundary_and_multiplicity():
    same_session = AT + 86400
    treatment = [Anchor("t", AT, 1, 0), Anchor("overlap", AT + 300, 1, 0)]
    controls = [Anchor("wrong_vol", same_session, 1, 1), Anchor("right", same_session + 86400, 1, 0)]
    assert match(treatment, controls, same_volatility=True) == [(treatment[0], controls[1])]
    history = PriceHistory()
    for i in range(13):
        history.add(bar(AT + i * 300, 99, 110 if i == 0 else 102, 98, 100))
    row = history.outcome(AT, 1, 98, 1)
    assert row["return_bps"] == 0 and row["mfe_bps"] == pytest.approx(200)
    assert row["mature_at"] == AT + 3600
    assert history.outcome(AT + 300, 1, 98, 1) is None
    assert paired_summary([(treatment[0], controls[0])], [1.0])["ci95"] is None
    assert holm([0.01, 0.04, None]) == [0.03, 0.08, None]


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    snapshot = tmp_path / "synthetic-source.sqlite3"
    snapshot.touch()
    derived = tmp_path / "synthetic-derived.sqlite3"
    with sqlite3.connect(derived) as db:
        db.executescript(DDL)
        c = synthetic_sequence()
        records = Records(db)
        records.location(c.level)
        records.candidate(c)
        db.execute("INSERT INTO coverage VALUES(?,?)", (AT - 300, AT + 2700))
        db.execute("INSERT INTO manifest VALUES(?)", (encode({
            "schema": DB_SCHEMA, "source_sha256": SOURCE_SHA, "lock_sha256": LOCK_SHA, "version": VERSION,
            "published": AT + 86400, "last_close": AT + 2700, "source_capture_latest": "SYNTHETIC",
        }),))
    monkeypatch.setattr("alisha.trade_confirmation_catalog.digest", lambda _: SOURCE_SHA)
    return ConfirmationCatalog(derived, snapshot=snapshot)


def moment(at):
    return datetime.fromtimestamp(at, UTC)


def test_packet_and_cutoff(catalog):
    hidden = catalog.packet(uid="candidate", known_at=moment(AT + 2700), valid_at=moment(AT + 2700))
    cutoff = {"known_at": moment(AT + 86400), "valid_at": moment(AT + 600)}
    waiting = catalog.packet(uid="candidate", **cutoff)
    assert hidden["status"] == "INSUFFICIENT_DATA" and hidden["sequence_id"] is None
    assert waiting["status"] == "WAIT" and waiting["stage"] == "DISPLACEMENT_CONFIRMED"
    assert waiting["evidence"]["MSS_CONFIRMED"] is None
    assert "H1_OPPOSES_DIRECTION" in waiting["contradictions"]
    assert waiting["execution_authorized"] is False
    assert waiting["strategy"] == STRATEGY
    schema_path = Path(__file__).parents[1] / "docs/trade_confirmation_v1/packet.schema.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    assert all(key in waiting for key in schema["required"])
    for key, spec in schema["properties"].items():
        if "const" in spec:
            assert waiting[key] == spec["const"]
