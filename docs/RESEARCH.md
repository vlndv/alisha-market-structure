# Structural confirmation research

The [V1 lock](trade_confirmation_v1/RESEARCH_SPECIFICATION_LOCK.md) and
[state machine](trade_confirmation_v1/CONFIRMATION_STATE_MACHINE.md) define the completed-bar
sequence. The [V2 lock](alisha_v2/V2_RESEARCH_SPECIFICATION_LOCK.md) defines the variant controls.
The [control deviation](alisha_v2/CONTROL_DEFINITION_DEVIATION.md) preserves the corrected V2
false-reclaim definition and the historical V1 limitation.

V1 found 35,371 sweeps, 117,424 transitions, and 33 complete confirmations. V2 counts were 33 for
strict V1, 35 for aligned M15, 40 for FVG retest, 65 for broken M15 pivot, and 38 for extended timing.
The counts are descriptive. V1 reported `NO_PREDICTIVE_EDGE_ESTABLISHED` and V2 reported
`INSUFFICIENT_INDEPENDENT_EVIDENCE`.

The [prospective freeze](prospective_confirmation_v1/FROZEN_STRATEGY_SPECIFICATION.md) and
[statistical plan](prospective_confirmation_v1/STATISTICAL_VALIDATION_PLAN.md) specify registration,
outcome maturity and censoring. The qualification remains `INSUFFICIENT_PROSPECTIVE_EVIDENCE`.
Independent prospective validation requires a separate evidence-collection and timestamping process.

The [V1](trade_confirmation_v1/packet.schema.json), [V2](alisha_v2/packet.schema.json), and
[prospective](prospective_confirmation_v1/packet.schema.json) schemas specify legacy evidence packets.
