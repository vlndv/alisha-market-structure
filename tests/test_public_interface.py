import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256

import pytest

from alisha import Bar, Evaluator, evaluate_history, research_qualification

CLOSE = datetime(2026, 1, 5, 12, 0, tzinfo=UTC)


def bar(close, available):
    identity = sha256(close.isoformat().encode()).hexdigest()
    return Bar(int(close.timestamp()), available.isoformat(), identity, 2000, 2002, 1999, 2001)


def test_history_uses_both_market_and_knowledge_cutoffs():
    earlier = CLOSE - timedelta(minutes=5)
    future = CLOSE + timedelta(minutes=5)
    visible = bar(earlier, CLOSE)
    delayed = bar(CLOSE, future)
    result = evaluate_history([visible, delayed, bar(future, future)], valid_at=CLOSE, known_at=CLOSE)
    packet = json.loads(json.dumps(result.evidence_packet(), allow_nan=False))
    assert packet["last_observation"]["id"] == visible.id
    assert packet["freshness"] == {"status": "STALE", "event_age_seconds": 300}
    assert packet["missing_evidence"] == ["COMPLETED_TIMEFRAME_CONTEXT"]
    assert packet["historical_qualification"] == research_qualification()
    assert packet["execution_authorized"] is False
    assert evaluate_history([visible, delayed, bar(future, future)], valid_at=CLOSE,
                            known_at=future).last_observation.id == delayed.id


def test_incremental_evaluation_matches_visible_history_and_rejects_invalid_updates():
    evaluator = Evaluator("ALISHA_V2_B")
    earlier = CLOSE - timedelta(minutes=5)
    first, second = bar(earlier, earlier), bar(CLOSE, CLOSE)
    evaluator.update(first, known_at=earlier)
    with pytest.raises(ValueError, match="unavailable"):
        evaluator.update(second, known_at=earlier)
    incremental = evaluator.update(second, known_at=CLOSE)
    history = evaluate_history([first, second], valid_at=CLOSE, known_at=CLOSE, strategy="ALISHA_V2_B")
    assert incremental.evidence_packet() == history.evidence_packet()
    with pytest.raises(ValueError, match="strictly ordered"):
        evaluator.update(second, known_at=CLOSE)
    with pytest.raises(ValueError, match="earlier cutoff"):
        evaluator.state(valid_at=earlier, known_at=CLOSE)
    with pytest.raises(ValueError, match="Unknown ALISHA variant"):
        Evaluator("unregistered")
