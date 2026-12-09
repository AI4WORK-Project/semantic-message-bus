<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Implementation findings

Issues discovered while implementing SEM-01 that the specification does not
resolve, or resolves at a level of detail the mapping/shapes need filled in.
Each is either a placeholder decision made to keep P0/P1 moving, or a real
open question that should be routed back to TTS/D4.1 or the Q-numbered list
in the spec (§12).

## F1 — `operator_order_lists` cannot express `sws:assignedTo`

**Status:** resolved (2026-09-29) by mapping FBK's real contract (F8).

Annex A gives operator→order assignment as `{"operator_order_lists": {"op_1": [15]}}`,
with the operator ID as a JSON object key, which a JSONPath reference cannot bind.
The scheduler's real output (FBK `instance_solution_schema.json`) uses the
array form `[{"operator": 0, "orders": [{"id": 15, "box": "A"}]}]`,
so the assignment is now mapped: `fillingtask/{orders[*].id}` with
`sws:assignedTo operator/{operator}` — CARML expands the multi-valued subject
template once per order. `FillingTaskShape` requires exactly one
`sws:assignedTo` per filling task, which also catches an order listed under
two operators (`ManufacturingCaseTest`, E2E-02).

## F2 — Root-level `schedule_date` has no obvious class in D4.2

**Status:** moot (2026-09-29): the real contract has no root date (F8).

Annex A's `schedule_date` does not exist in the scheduler's output: dates
appear only per order, in the columnar `orders.date` array (F9). The
placeholder `msws:PackagingSchedule` / `msws:hasScheduleDate` are no longer
referenced by any mapping or shape; they stay in the placeholder ontology
only until TTS delivers the real one. The need for a *schedule* individual
did not go away, though — see F7 and Q16.

## F3 — Property names verified against the placeholder ontology only

**Status:** expected; flagged per spec instruction.

Per spec line 400: *"Property names above follow the D4.2 chapter and must be
verified against the current `msws.ttl` / `sws.ttl` before the mapping is
authored."* No authoritative ontology exists yet (§1 explicitly puts
ontology content out of scope for SEM-01), so
[artefacts/ontologies/](../artefacts/ontologies/) contains a **minimal
placeholder subset**, not the TTS deliverable. Every class and property the
mapping and shapes reference is drawn from Annex A and the decisions log,
plus the terms the real FBK contract needs that D4.2 does not name
(`msws:Drawer`, `msws:hasBoxSize`, `msws:hasDrawerSize`, `msws:hasDrawerLevel`,
`msws:isEnabled`, `msws:holdsBoxType`, `msws:replenishesDrawer`). Those are
marked **PROPOSED** in `msws.ttl` and are a request to TTS (F8, Q17), not a
decision.

**Action before pilot use:** replace `artefacts/ontologies/*.ttl` wholesale
with the TTS artefact, set `manifest.yaml`'s `ontologyVersion` to its
`owl:versionInfo`, then run the test suite. Any class or property the
mapping or shapes use that the real ontology does not declare now fails
the deployment outright (`ArtefactConsistency`, spec-conformance R6), with
the full list of undeclared terms — the "verify against msws.ttl" step of
Annex A, automated.

## F4 — Kafka Streams `processing.exception.handler.global.enabled`

**Status:** informational, not actioned.

Kafka Streams 4.3 (checked on 4.3.2) warns on every start that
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

The [2026-09-29 re-run](benchmarks/P2-fbk-contract-2026-09-29.md) on the
real FBK contract confirms it: serialization is 92 % of the 260 ms a
500-order schedule takes.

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

**Status:** open; deviation from spec §4.4 and Annex A. Now blocked on the
producer, not on the mapping language.

Spec §4.4 gives, as its example of a deterministic template, "a task
individual from the schedule date, operator and order", and Annex A mints
`d:fillingtask/2026-07-09/op_1/15`. The mapping mints `d:fillingtask/15`
and `d:replenishtask/17/drawer-3`.

Why, with the real contract (F8):
- there is **no schedule date or schedule identifier** anywhere in the
  scheduler's output — nothing to put in the IRI;
- the operator *is* now in scope (F1), but it is a positional index (F10),
  so putting it in the IRI would make identity depend on list order.

Consequence: task identity is *order* identity. The IRIs are deterministic
and replay-stable (S7 holds — E2E-05), and nothing collides within one
schedule. But when the same order is re-planned in a later schedule, both
schedules describe the same `d:fillingtask/15`; in an accumulating store
(the optional knowledge graph, P4) facts from both would merge onto one
individual. The same missing identifier is why the solver metadata (Q16)
has nothing to hang on.

Options (owner decision — FBK with TTS; tracked as Q-N2 in
[open-questions-plan.md](open-questions-plan.md)):
1. **Recommended:** FBK adds a `schedule_id` (and ideally `created_at`) at
   the root of the solution. Filling tasks then become
   `d:schedule/{id}/fillingtask/{order}` and the solver metadata maps onto
   `d:schedule/{id}`. A backwards-compatible producer change.
2. The publisher (Q-N1) sets the Kafka record key to a schedule id and the
   pipeline uses it. Needs a pipeline feature: the record key is not visible
   to RML today.
3. Declare order identity intended (re-planning updates the task) and amend
   §4.4 / Annex A instead.

The golden file `artefacts/tests/manufacturing/valid-schedule.expected.ttl`
states this deviation, so a fix shows up as a deliberate golden-file change.

## F8 — SEM-01 Annex A is not the scheduler's real contract

**Status:** resolved in the artefacts (2026-09-29); spec text still to amend.

Annex A was the only payload description available when the mapping was
written. FBK's repository (AI4WORK-Project/manufacturing-scheduler, pinned
at `f8495e9`) documents the real output of `POST /schedule`, and the two
share almost no structure:

| | Annex A | Real contract |
|---|---|---|
| root date | `schedule_date` | none |
| operators | object keys `op_1` | `operators: <int>` + `operator_order_lists: [{operator: int, orders: [{id, box}]}]` |
| orders | array of records with id, box, dimensions | **columnar**: `orders: {date:[], order:[], item:[], height:[], ...}` |
| drawers | not modelled | `drawers: {lower_level/upper_level: [{drawer, size, enabled}]}` + `drawer_box_mapping` |
| replenishments | `{drawer, box, start_time, blocks_order}` | `{drawer, box, order_id}` (no time) |
| extra | – | `box_constructions`, `solver`, `is_solution_optimal`, `index_of_fragmentation` |

The old mapping would have dead-lettered **every** real message. It has been
replaced by `fbk-solution.yarrrml.yml` and `fbk-solution.shapes.ttl`, the
fixtures were rewritten in the real shape, and
[`tools/check-fbk-contract.sh`](../tools/check-fbk-contract.sh) now checks, in
CI, that every fixture validates against FBK's JSON Schema and that FBK's own
500-order example maps to a conformant graph
([testing/fbk-contract.md](testing/fbk-contract.md)).

**Action:** Annex A of SEM-01 should point at FBK's schema instead of
restating a payload; the D4.8 §2.2.4 revision carries a comment to that effect.

## F9 — Parts of the real contract are not mappable declaratively

**Status:** open; accepted for the pilot, owner decision on the fix.

JSONPath references in RML see values, never positions. Three parts of FBK's
output encode meaning by position:
- **`orders` is columnar** — `orders.order[i]`, `orders.date[i]`,
  `orders.item[i]`, `orders.height[i]`… describe order *i*. Zipping parallel
  arrays needs the index. So per-order date, item and dimensions are not
  mapped; orders are typed from `operator_order_lists` (id and box type).
- **Execution sequence** — the order of each operator's `orders` list is the
  order the operator works in. `sws:hasNextTask` (or a sequence number) needs
  the position. This is also why the D4.8 claim "a SPARQL query can retrieve
  an operator's executable work sequence" does not hold yet.
- **`box_constructions`** — an integer array with no key; `msws:FormingTask`
  (box forming) therefore cannot be minted (Q-N4). FBK's validator
  (`manufacturing/validator.py`, `f8b638d`) shows what it means:
  `box_constructions[i]` is the drawer the *i*-th box is taken from, in
  construction sequence (orders by start time).

Consequence for validation (2026-10-06): FBK's feasibility rules that follow
drawer levels over that sequence — replenishments that overlap in time, a
drawer used while empty or under replenishment, a drawer replenished while
full, minimum remaining boxes, round-robin assignment — cannot be shapes. A
schedule can therefore conform and be infeasible; the repository's own
`valid-schedule.json` is one
([semantic-validations.md](semantic-validations.md#fbks-validator-and-the-shapes)).
The rules the graph can show are encoded since shapes 0.4.0.

Options: (1) FBK emits row-form orders and an explicit `position` per list
entry (cheapest, backwards-compatible if added alongside); (2) a declared,
versioned pre-processing step (a JSON→JSON transform before RML) — a new
moving part the spec does not have; (3) RML-LV (logical views with
`rml:index`), once CARML supports it.

## F10 — Operator identifiers are positional indices

**Status:** open; semantic concern for consumers, owner FBK / pilot.

`operator_order_lists[].operator` is an integer `0..operators-1` — an index
into this solution, not a person or a station. `d:operator/0` in two
schedules is not necessarily the same human; an accumulating store would
merge them. The mapping types the individual `msws:FillOperator` and
`sws:HumanActor` as the spec asks, but consumers must treat operator IRIs as
*schedule-local* until the producer supplies a stable identity (or F7 option 1
scopes them under the schedule: `d:schedule/{id}/operator/0`). The WP5
consumer (`ReplenishmentAlertConsumer`) only uses them to group alerts within
one schedule, which is safe.

## F11 — Real messages approach Kafka's default record size

**Status:** resolved with guardrails (2026-09-29).

FBK's 500-order example is 124 KB and maps to 3,593 triples: 156 KB of
compact JSON-LD, 328 KB pretty-printed. Kafka's default maximum record is
about 1 MiB (producer `max.request.size`, topic `max.message.bytes`), so a
pilot-sized schedule of ~1,500 orders would already fail if pretty-printed —
and a producer rejection used to fail the stream task on the same input
forever. Now:
- `SEMBUS_MAX_RECORD_BYTES` (default 1,000,000): a larger semantic document
  is dead-lettered at stage `mapping` with the size in the reason;
- the dead-letter envelope never exceeds it either: it drops the mapped
  JSON-LD first, then truncates the SHACL report, and only as a last resort
  omits the original payload (pointing at source topic/partition/offset),
  recording every omission in the envelope;
- the producer's `max.request.size` is raised to match the limit;
- Helm defaults to compact JSON-LD (`output.jsonldPretty: false`).

**Update 2026-10-06 (R1).** FBK's own `tests/instances/large_*drawers_*.json`
solve to 4,000-order schedules whose compact JSON-LD is ~1.26 MB, over the
default limit: they would be dead-lettered at stage `mapping`. The limit is
working as designed; whether pilot schedules reach this size is a question for
FBK (Ask 1), and the answer decides between raising `SEMBUS_MAX_RECORD_BYTES`
together with the broker's `message.max.bytes`, or splitting the schedule.
