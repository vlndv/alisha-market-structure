# ALISHA Market Structure

ALISHA evaluates completed XAUUSD M5 BID candles for liquidity sweeps, reclaims, displacement,
meaningful market structure shifts, first retracement, and defence. It returns deterministic structural
states and evidence packets. Structural confirmation does not establish predictive profitability.
ALISHA does not place orders.

## Installation

Python 3.11 and 3.14 are tested. From a source checkout, run `python -m pip install .`. For an offline
installation, use `python -m pip install --no-index --no-deps alisha-1.0.0-py3-none-any.whl`.
The runtime has no third-party dependencies. See [installation and tests](docs/INSTALLATION.md).

## Evaluate synthetic history

~~~python
from datetime import UTC, datetime
from hashlib import sha256

from alisha import Bar, evaluate_history

close = datetime(2025, 1, 2, 12, 0, tzinfo=UTC)
bar = Bar(int(close.timestamp()), close.isoformat(),
          sha256(b"synthetic-candle").hexdigest(), 2650.0, 2651.0, 2649.0, 2650.5)
result = evaluate_history([bar], valid_at=close, known_at=close)
packet = result.evidence_packet()
assert packet["execution_authorized"] is False
~~~

Use the [Python API](docs/API.md) and [research methodology](docs/RESEARCH.md) to integrate ALISHA.

## Research findings

V1 found 33 complete historical confirmations in 35,371 sweep candidates and reported
`NO_PREDICTIVE_EDGE_ESTABLISHED`. V2 tested alternative geometries and reported
`INSUFFICIENT_INDEPENDENT_EVIDENCE`. Prospective research retained
`INSUFFICIENT_PROSPECTIVE_EVIDENCE`. The library includes synthetic tests and research contracts.
Market archives are separate inputs and remain subject to their source terms.

[Apache License, Version 2.0](LICENSE)
