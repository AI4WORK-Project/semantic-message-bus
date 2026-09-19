# Implementation findings

Issues discovered while implementing SEM-01 that the specification does not
resolve, or resolves at a level of detail the mapping/shapes need filled in.
Each is either a placeholder decision made to keep P0/P1 moving, or a real
open question that should be routed back to TTS/D4.1 or the Q-numbered list
in the spec (§12).

## F1 — `operator_order_lists` cannot express `sws:assignedTo`

**Status:** open, unmapped.

The manufacturing payload (spec Annex A) gives operator→order assignment as
`{"operator_order_lists": {"op_1": [15]}}` — the operator ID is a **JSON
object key**, not a value. JSONPath (the referenceFormulation in use, per the
technology stack §6) has no construct to bind an object's own keys as
iteration values; `$.operator_order_lists.*` yields the *array* `[15]`, with
the key `op_1` unrecoverable at that point in the expression.

Consequences:
- `sws:assignedTo` (task → operator) is **not populated** by the current
  mapping. `msws:FillingTask` individuals are typed and linked to their order
  and their blocking replenishment, but not to an operator.
- The worked example in Annex A shows `sws:assignedTo` populated in its
  target JSON-LD; the shipped mapping does not reproduce that edge for this
  reason.

Options for a real fix (not applied — needs an owner decision, not a
workaround baked into the mapping):
1. Ask FBK to change the payload shape to an array of
   `{operator, orders: [...]}` records, which JSONPath can iterate normally.
   Cheapest, but changes a producer's payload (tension with S14's spirit of
   non-invasiveness, though S14 only protects consumers of *existing* topics,
   not future payload evolution).
2. Switch this one logical source to a mapping language/engine that can
   iterate object keys (e.g. a custom `carml` `LogicalSourceResolver`, or a
   pre-processing step that flattens `operator_order_lists` into an array
   before the RML stage) — adds a moving part FTS/UNP would need to own.
3. Leave unmapped, as done here, and document the gap for the pilot.

## F2 — Root-level `schedule_date` has no obvious class in D4.2

**Status:** resolved with a placeholder class; needs TTS confirmation.

The scheduler payload's `schedule_date` sits at the document root, describing
the *batch* of orders/operators/replenishments, not any individual order or
task. D4.2's chapter does not name a class for "the schedule as a whole".

Introduced `msws:PackagingSchedule` / `msws:hasScheduleDate` in the
placeholder ontology ([artefacts/ontologies/msws.ttl](../artefacts/ontologies/msws.ttl))
so the field is not silently dropped. **This class does not exist in the
authoritative ontology** and must be confirmed, renamed, or replaced once
TTS delivers the real `msws.ttl` (spec line 400 already flags this
verification step for existing properties; this is the same requirement
extended to a property the mapping needed but Annex A does not show).

## F3 — Property names verified against the placeholder ontology only

**Status:** expected; flagged per spec instruction.

Per spec line 400: *"Property names above follow the D4.2 chapter and must be
verified against the current `msws.ttl` / `sws.ttl` before the mapping is
authored."* No authoritative ontology exists yet (§1 explicitly puts
ontology content out of scope for SEM-01), so
[artefacts/ontologies/](../artefacts/ontologies/) contains a **minimal
placeholder subset**, not the TTS deliverable. Every class and property the
mapping and shapes reference is drawn from Annex A and the decisions log —
`msws:PackagingSchedule` and `msws:hasScheduleDate` (F2) are the only
additions beyond what Annex A shows.

**Action before pilot use:** replace `artefacts/ontologies/*.ttl` wholesale
with the TTS artefact, then re-run `tools/compile-mappings.sh` and the test
suite; any renamed property will fail loudly (missing-mapping/shape errors
or SHACL violations) rather than silently mismapping, which is the entire
point of S3.

## F4 — Kafka Streams `processing.exception.handler.global.enabled`

**Status:** informational, not actioned.

Kafka Streams 4.3.0 warns on every start that
`processing.exception.handler.global.enabled` should be set ahead of its
Kafka 5.0 default-flip. It only affects global-store/KTable processing,
which this topology does not use (no global tables, no joins) — left at the
framework default and noted here so it isn't mistaken for an unaddressed
warning later.
