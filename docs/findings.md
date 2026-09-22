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
with the TTS artefact, set `manifest.yaml`'s `ontologyVersion` to its
`owl:versionInfo`, then run the test suite. Any class or property the
mapping or shapes use that the real ontology does not declare now fails
the deployment outright (`ArtefactConsistency`, spec-conformance R6), with
the full list of undeclared terms — the "verify against msws.ttl" step of
Annex A, automated.

## F4 — Kafka Streams `processing.exception.handler.global.enabled`

**Status:** informational, not actioned.

Kafka Streams 4.3.0 warns on every start that
`processing.exception.handler.global.enabled` should be set ahead of its
Kafka 5.0 default-flip. It only affects global-store/KTable processing,
which this topology does not use (no global tables, no joins) — left at the
framework default and noted here so it isn't mistaken for an unaddressed
warning later.

## F5 — JSON-LD serialization, not SHACL validation, is the throughput bottleneck

**Status:** open, needs attention before the shapes get more validation logic.

The [P2 benchmark](benchmarks/P2-manufacturing-shapes-2026-09-21.md) on the
real manufacturing mapping and shapes found `JsonLdSerializer` costing
6–10× what `RmlMappingEngine.map` costs and 10–60× what `ShapeValidator.validate`
costs, at every graph size tested. Spec §8.1 anticipated SHACL as the risk
("published benchmarks put non-trivial shape sets in the
hundreds-of-milliseconds range... incremental validation in Jena is still
work in progress") — on this evidence, that risk didn't materialize, and a
different one did instead.

Likely cause: `JsonLdSerializer` round-trips the graph through N-Quads text
(Jena write → Titanium `fromRdf`/`compact` reparse) plus a full tree walk for
the canonical ordering (spec §8.3). None of that is inherent to JSON-LD as a
format.

The pipeline now exports `sembus_serialization_duration_seconds` (p50/p95/p99)
per route alongside the mapping and validation timers, so this can be
watched in production rather than only in the benchmark.

**Action:** before spending effort on shape/mapping optimization for
throughput reasons, profile and optimize `JsonLdSerializer` first — it's
where the time actually goes. Binary RDF (spec Q14, Jelly) is one option
already named in the spec; a more direct RDF→JSON-LD path that avoids the
double parse is another, unexplored one.

## F6 — Per-thread throughput degraded with more threads in the P2 benchmark

**Status:** open, unresolved, needs profiling on dedicated hardware.

The same benchmark's concurrent run (each thread with its own independent
engine instances, exactly as the real topology does — see
`SemanticTopologyBuilder`) showed aggregate throughput *falling* as thread
count rose: ~593/sec at 1 thread → ~311/sec at 8 threads, not merely
flattening. Spec §4.1 relies on stages 2–3 being "stateless and
deterministic per record... allows horizontal scaling by partition" — the
statelessness held (no shared mutable state was introduced), but the
scaling didn't.

The benchmark report is explicit that this was measured on a laptop sharing
CPUs with Docker Desktop and everything else running on the machine, not a
dedicated host — so host contention is a real, unruled-out explanation, not
just a caveat. A concrete alternative hypothesis (untested here): RDF4J,
Jena, and/or Titanium may hold static/shared state (interned IRIs, a shared
document loader or context cache) that serializes concurrent calls even
across independently-constructed engine instances.

**Action:** re-run `tools/run-benchmark.sh --threads=N` on dedicated,
quiet multi-core hardware, ideally under async-profiler/JFR, before this
finding is used to inform `SEMBUS_STREAM_THREADS` or `replicaCount` sizing
in [docs/PRODUCTION.md](PRODUCTION.md). If it reproduces there, the
horizontal-scaling premise in spec §4.1 needs revisiting, not just a config
change.

## F7 — Task IRIs omit the schedule date and the operator

**Status:** open, documented deviation from spec §4.4 and Annex A.

Spec §4.4 gives, as its example of a deterministic template, "a task
individual from the schedule date, operator and order", and Annex A mints
`d:fillingtask/2026-07-09/op_1/15` and `d:replenishtask/2026-07-09/drawer-3/15`.
The mapping mints `d:fillingtask/15` and `d:replenishtask/15/drawer-3`.

Why: in RML with a JSONPath reference formulation, a triples map's
references are scoped to the record its iterator selects. The task maps
iterate `$.orders[*]` / `$.replenishments[*]`; `schedule_date` lives at the
document root and is out of scope, and the operator is only available as an
object key (F1). A root-level iterator with multi-valued references would
bring the date into scope but produces a cartesian product (every task
linked to every order) as soon as an event holds more than one order.

Consequence: task identity is currently *order* identity. The IRIs are
still deterministic and replay-stable (S7 holds — E2E-05), and within one
event nothing collides. But if the same order is scheduled in two events
for different dates, both events describe the same `d:fillingtask/15`; in
an accumulating store (the optional knowledge graph, P4) its properties
from both schedules would merge onto one individual.

Options (owner decision — TTS with FBK):
1. Declare it intended: one filling task per order, re-planning updates it.
   Then update Annex A / §4.4 rather than the mapping.
2. Have the producer carry `schedule_date` (and the operator, per F1) on each
   order/replenishment record, so the templates can include them.
3. Move to an RML engine/profile with logical views or parent references
   (RML-LV), which can join the root field into the nested iteration.

The golden file `artefacts/tests/manufacturing/valid-schedule.expected.ttl`
states this deviation, so a fix shows up as a deliberate golden-file change.
