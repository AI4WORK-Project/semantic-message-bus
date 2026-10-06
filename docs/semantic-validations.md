<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Defining semantic validations

A deeper reference on SHACL shapes than [GUIDE.md §3.1](GUIDE.md#31-adding-or-tightening-a-shacl-constraint)
— that section is the quick "how do I add one" recipe; this document is the
"what are my options and why" one. Read GUIDE.md first if you haven't.

## What a shape is checking, and what it isn't

A SHACL shape validates the **graph the mapping already produced** — it has
no visibility into the original payload, and it cannot fix, transform, or
derive anything. If a required property is missing from the graph, that's
almost always because the *mapping* didn't populate it (check
`artefacts/mappings/<domain>/*.yarrrml.yml` first), not because the shape is
wrong. Adding a `sh:minCount 1` for a property the mapping never emits just
turns every message into a dead-letter one.

Shapes are validated **once per message, on the hot path** (spec §4.1 stage
3) — this is the single fact that governs every decision below.

## What every route gets without writing a shape

Two layers of validation run on every record, and their results land in the
same SHACL report (so the dead-letter envelope has one format):

1. **The route's shapes** (`artefacts/shapes/<domain>/*.shapes.ttl`) —
   everything in this document.
2. **The output contract** (`OutputContract`, spec §4.3 and S8) — checks no
   domain shape can express, because a shape only sees the nodes it targets:

| Check | Why | Report component |
|---|---|---|
| Every node has an `rdf:type` | §4.3 promises "typed nodes each carrying an `@id`". An untyped node is invisible to every `sh:targetClass` shape and would otherwise be published unvalidated — typically a reference to an entity the event does not describe | `contract:TypedNodeConstraintComponent` |
| Every individual is in the instance namespace | S8 — individuals and vocabulary never share a namespace | `contract:InstanceNamespaceConstraintComponent` |
| Every property and class is in a vocabulary namespace | S8 | `contract:VocabularyNamespaceConstraintComponent` |

(`contract:` is `https://ontology.ai4work.eu/shapes/contract#`; the
namespaces come from `artefacts/manifest.yaml`.) The contract is not
optional and not configurable per route — it is part of the message
contract consumers rely on.

And one check at deployment rather than per record: **every class and
property a shape (or mapping) uses must be declared in the ontologies under
`artefacts/ontologies/`**, and the ontologies' `owl:versionInfo` must match
the manifest. A shape targeting `msws:PackingOrder` when the ontology says
`msws:PackagingOrder` stops the pipeline from starting, instead of silently
validating nothing.

## v1 scope: SHACL Core, deliberately

Spec §8.1 restricts v1 to **cardinality, datatype, and class membership**,
and D4.8 (Q4) adds **value ranges** — all SHACL Core, no `sh:sparql`
constraints. This isn't a permanent ban, but it is a default you should not
casually cross:

| Constraint kind | SHACL vocabulary | Example |
|---|---|---|
| Cardinality | `sh:minCount`, `sh:maxCount` | "exactly one order id" |
| Datatype | `sh:datatype` | "must be `xsd:integer`" |
| Class membership | `sh:class` + `sh:nodeKind sh:IRI` | "must reference a `msws:PackagingBoxType` individual, by IRI" |
| Value range | `sh:in`, `sh:minInclusive`, … | "box size is one of S, M, L" |
| Cross-node rule | `sh:equals` on a sequence path, `sh:or` | "a replenished drawer holds the box type it is replenished with" |

The last row is still SHACL Core: property paths and logical constraints
are evaluated by the same engine as a `sh:minCount`, without a SPARQL query.

The [P2 benchmark](benchmarks/) confirms this scope is cheap on real
shapes: Jena's SHACL validation was the **fastest** of the three pipeline
stages measured, 60× cheaper than JSON-LD serialization at p50. That's
evidence for *this specific shape set at this scope* — it is not a blanket
license to add arbitrary SPARQL-based constraints without re-measuring.
**If you add a `sh:sparql` constraint, re-run `tools/run-benchmark.sh`
before merging** and note the before/after in a new report under
`docs/benchmarks/`.

## The shipped manufacturing shapes

[`artefacts/shapes/msws/fbk-solution.shapes.ttl`](../artefacts/shapes/msws/fbk-solution.shapes.ttl)
validates the graph that
[`fbk-solution.yarrrml.yml`](../artefacts/mappings/msws/fbk-solution.yarrrml.yml)
produces from FBK's scheduler solution
([findings.md](findings.md) F8). Every rule below was checked against FBK's
own 500-order example and against its solver's real output on
`tests/instances/` before it was encoded
([testing/fbk-contract.md](testing/fbk-contract.md)). Since shapes 0.4.0
the drawer and replenishment rules mirror FBK's own feasibility validator
(`manufacturing/validator.py`, FBK `f8b638d`) wherever the graph can show
them — see [below](#fbks-validator-and-the-shapes).

| Shape | Target | Checks |
|---|---|---|
| `FillOperatorShape` | `msws:FillOperator` | IRI node |
| `PackagingOrderShape` | `msws:PackagingOrder` | exactly one `xsd:integer` `hasOrderID`; exactly one `hasPackagingBox`, a `msws:PackagingBoxType` of the same schedule (listed in `boxes`) |
| `PackagingBoxTypeShape` | `msws:PackagingBoxType` | exactly one `hasBoxSize`, in `("S" "M" "L")` |
| `FillingTaskShape` | `msws:FillingTask` | exactly one `fillsOrder` (a `msws:PackagingOrder`); **exactly one `sws:assignedTo`** (a `msws:FillOperator`) — an order that appears in two operators' lists gets two and fails; every `waitsForTask` is a `msws:ReplenishTask`; **at most one `waitsForTask`** — two replenishments starting at the same order overlap |
| `ReplenishTaskShape` | `msws:ReplenishTask` | exactly one `xsd:integer` `hasDrawerID`, one `replenishWith` (box type), one `replenishesDrawer` (a `msws:Drawer`); **the replenished drawer holds the replenishment box**: `sh:path ( msws:replenishesDrawer msws:holdsBoxType ) ; sh:equals msws:replenishWith` (Q17) |
| `DrawerShape` | `msws:Drawer` | exactly one `xsd:integer` `hasDrawerID`; one `hasDrawerSize` in S/M/L; one `hasDrawerLevel` in `("lower" "upper")` — a drawer id listed on both levels gets two and fails; one `xsd:boolean` `isEnabled`; at most one `holdsBoxType` (a box type of the schedule); **a disabled drawer holds nothing**: `sh:or ( [ isEnabled hasValue true ] [ holdsBoxType maxCount 0 ] )` (Q17) |
| `EnabledDrawerShape` | `msws:Drawer` | **an enabled drawer holds a box type**: `sh:or ( [ isEnabled hasValue false ] [ holdsBoxType minCount 1 ] )` — with `DrawerShape`, a drawer holds a box type exactly when it is enabled |
| `BoxFitsDrawerShape` | `msws:Drawer` | **the box fits the drawer** (S < M < L): `sh:or` of three branches — an L drawer; an M drawer whose box size is in `("S" "M")`; any drawer whose box size is in `("S")` (vacuously true for a drawer with no box) |
| `OrderedBoxTypeShape` | `sh:targetObjectsOf msws:hasPackagingBox` | **a box type that is ordered is held by some drawer**: `[ sh:inversePath msws:holdsBoxType ] ; sh:minCount 1` — otherwise the order cannot be built |
| `WaitingTaskShape` | `sh:targetSubjectsOf msws:waitsForTask` | whatever waits for a replenish task is a `msws:FillingTask` — catches a replenishment whose `order_id` is in no operator's list |

Deliberately **not** encoded: "drawer size = box size". The real solution
places M boxes in L drawers and S boxes in M drawers; the rule is "fits in an
equal or larger drawer", which `BoxFitsDrawerShape` spells out per size
because SHACL Core has no ordering over string size classes. Nor can the
shapes check anything the mapping does not carry (per-order dates and
dimensions, execution order, solver metadata — findings F9, Q16).

### FBK's validator and the shapes

FBK's `manufacturing/validator.py` simulates a plan step by step. Its rules,
and where each one stands here:

| FBK rule | Here |
|---|---|
| `mapping`: a disabled drawer holds nothing | `DrawerShape` (since 0.3.0) |
| `mapping`: every enabled drawer holds a box | `EnabledDrawerShape` |
| `mapping`: the box fits the drawer | `BoxFitsDrawerShape` |
| `mapping`: drawer mapped twice (to different boxes) | `DrawerShape`, `holdsBoxType maxCount 1` |
| `replenishment`: the drawer holds the replenishment's box | `ReplenishTaskShape`, `sh:equals` (since 0.3.0) |
| `replenishment`: the order exists | `WaitingTaskShape` and the output contract (since 0.3.0) |
| `replenishment-overlap`: two start at the same order | `FillingTaskShape`, `waitsForTask maxCount 1` |
| `constructions`: an ordered box type is in some drawer | `OrderedBoxTypeShape` |
| `operators`: an order listed under two operators | `FillingTaskShape`, `assignedTo maxCount 1` (since 0.3.0) |
| `replenishment-overlap`: a replenishment starts while another runs | **not checkable** — needs the order's position in the construction sequence (F9) |
| `operators`: round-robin order and position in each list | **not checkable** — list positions are not mapped (F9) |
| `constructions`, `drawer-selection`, `minimum-remaining`, `replenishment` (drawer full when replenished): drawer levels over time | **not checkable** — needs `box_constructions` and the sequence (F9) |
| `input-copy`: input fields echoed unchanged | **not checkable** — the request is not on the bus |

So a schedule can conform and still be infeasible. `valid-schedule.json` is
one: FBK's validator reports that it replenishes drawer 3 while it is still
full and that its `box_constructions` do not follow the construction
sequence — both sequence rules. All of FBK's real solver output passes both
FBK's validator and the shapes ([testing/fbk-contract.md](testing/fbk-contract.md)).

### What the non-conformant fixtures produce

[`invalid-schedule.json`](../artefacts/tests/manufacturing/invalid-schedule.json)
is valid against FBK's JSON Schema; each of its four defects is only visible
in the graph, across records:

| Defect in the payload | Focus node | `sh:message` |
|---|---|---|
| `replenishments: [{"drawer": 1, "box": "F", "order_id": 17}]`, but `drawer_box_mapping` gives drawer 1 box A | `d:replenishtask/17/drawer-1` | "A drawer can only be replenished with the box type the schedule assigns to it (drawer_box_mapping)." |
| `drawer_box_mapping` assigns box F to drawer 4, which is `"enabled": false` | `d:drawer/4` | "A disabled drawer must not be assigned a box type (drawer_box_mapping)." |
| order 16 is in both operator 0's and operator 1's `orders` | `d:fillingtask/16` | "Every order must be assigned to exactly one operator (it must appear in exactly one operator_order_lists entry)." |
| drawer 3 is enabled but has no `drawer_box_mapping` entry (box F went to drawer 4 instead) | `d:drawer/3` | "An enabled drawer must be assigned a box type (every enabled drawer needs an entry in drawer_box_mapping)." (since shapes 0.4.0) |

`sh:equals` reports one result per differing value, so the first defect
appears twice in the report (value `d:boxtype/A` and value `d:boxtype/F`).
`ManufacturingCaseTest.semanticViolationsBeyondAJsonSchemaAreEachNamed`
asserts all four messages; E2E-02 asserts the first three.

[`infeasible-drawers.json`](../artefacts/tests/manufacturing/infeasible-drawers.json)
breaks the rules shapes 0.4.0 added from FBK's validator — again valid
against FBK's JSON Schema, and FBK's validator reports the same defects:

| Defect in the payload | Focus node | `sh:message` |
|---|---|---|
| drawer 4 is enabled, but `drawer_box_mapping` gives it no box | `d:drawer/4` | "An enabled drawer must be assigned a box type (every enabled drawer needs an entry in drawer_box_mapping)." |
| box A (size L) is mapped to drawer 3 (size M) | `d:drawer/3` | "The box type assigned to a drawer must fit it: its size must not exceed the drawer's (S < M < L; drawer_box_mapping)." |
| two replenishments (drawers 1 and 3) both have `order_id` 17 | `d:fillingtask/17` | "At most one replenishment can start at an order (replenishments with the same order_id overlap)." |
| order 17 uses box F, which no drawer holds | `d:boxtype/F` | "A box type used by an order must be held by at least one drawer (drawer_box_mapping), or the order cannot be built." |

`ManufacturingCaseTest.drawerAndReplenishmentRulesOfFbksValidatorAreEachNamed`
asserts all four, and that nothing else is reported.

[`dangling-replenishment.json`](../artefacts/tests/manufacturing/dangling-replenishment.json)
has a replenishment for `order_id` 99, which no operator's list contains:
`d:fillingtask/99` is untyped, so the output contract reports
`contract:TypedNodeConstraintComponent` and `WaitingTaskShape` adds "A
replenishment's order_id must name an order assigned to an operator in the
same schedule: …"
(`ManufacturingCaseTest.aReplenishmentForAnOrderNotInTheScheduleIsNonConformant`, E2E-04).

## Constraint cookbook

All examples below are excerpted from or modeled on
[`artefacts/shapes/msws/fbk-solution.shapes.ttl`](../artefacts/shapes/msws/fbk-solution.shapes.ttl)
— copy the real file's prefixes, not these snippets in isolation.
Some examples use **illustrative properties** (`msws:hasPriority`,
`msws:hasBatchCode`) that the ontology does not declare: declare a property
in `artefacts/ontologies/` (and populate it in the mapping) before a shape
uses it, or the pipeline refuses to start. `msws:hasWidth` is declared but
not populated by the current mapping — FBK's per-order dimensions are
columnar and not mappable ([findings.md](findings.md) F9) — so a shape
requiring it would dead-letter every message.

**Required, single-valued property:**
```turtle
sh:property [
    sh:path msws:hasOrderID ;
    sh:datatype xsd:integer ;
    sh:minCount 1 ; sh:maxCount 1 ;
    sh:message "A packaging order must carry exactly one xsd:integer order id." ;
] .
```

**Reference to another typed individual** (always pair `sh:class` with
`sh:nodeKind sh:IRI` — this is the shape-level enforcement of S7's "no blank
nodes" rule, in addition to the code-level check in
[`OutputInvariants`](../pipeline/src/main/java/eu/ai4work/semantic/mapping/OutputInvariants.java);
defense in depth, not redundant):
```turtle
sh:property [
    sh:path msws:hasPackagingBox ;
    sh:class msws:PackagingBoxType ;
    sh:nodeKind sh:IRI ;
    sh:minCount 1 ; sh:maxCount 1 ;
    sh:message "A packaging order must use exactly one box type listed in the same schedule (boxes)." ;
] .
```

**Numeric range** (a plain property constraint, not SPARQL — cheap):
```turtle
sh:property [
    sh:path msws:hasWidth ;
    sh:datatype xsd:integer ;
    sh:minCount 1 ; sh:maxCount 1 ;
    sh:minExclusive 0 ;
    sh:message "Box width must be exactly one positive xsd:integer." ;
] .
```

**Optional, but bounded when present** (no `sh:minCount` — omission is
fine — but if present, at most one and it must conform):
```turtle
sh:property [
    sh:path msws:hasPriority ;
    sh:datatype xsd:integer ;
    sh:maxCount 1 ;
    sh:minInclusive 1 ; sh:maxInclusive 5 ;
    sh:message "Priority, when given, must be an integer between 1 and 5." ;
] .
```

**Enumerated values** — `sh:in`, still a plain property constraint, not
SPARQL:
```turtle
sh:property [
    sh:path msws:hasBoxSize ;
    sh:in ( "S" "M" "L" ) ;
    sh:minCount 1 ; sh:maxCount 1 ;
    sh:message "A box type must have exactly one size, one of S, M or L." ;
] .
```

**Two nodes must agree** — `sh:equals` with a sequence path compares a value
reached through another node with a value on the focus node. The replenished
drawer's box type must be the replenishment's box type:
```turtle
sh:property [
    sh:path ( msws:replenishesDrawer msws:holdsBoxType ) ;
    sh:equals msws:replenishWith ;
    sh:message "A drawer can only be replenished with the box type the schedule assigns to it (drawer_box_mapping)." ;
] .
```

**Conditional rule** — "if disabled, then no box type" written as
"enabled, or no box type" with `sh:or` at the node level:
```turtle
shp:DrawerShape
    sh:or (
        [ sh:path msws:isEnabled ; sh:hasValue true ]
        [ sh:path msws:holdsBoxType ; sh:maxCount 0 ]
    ) ;
    sh:message "A disabled drawer must not be assigned a box type (drawer_box_mapping)." .
```

**Uniqueness through cardinality** — a duplicate in the source often shows up
as a second value in the graph. An order listed under two operators yields two
`sws:assignedTo` values on one filling task, so `sh:maxCount 1` catches it:
```turtle
sh:property [
    sh:path sws:assignedTo ;
    sh:class msws:FillOperator ;
    sh:nodeKind sh:IRI ;
    sh:minCount 1 ; sh:maxCount 1 ;
    sh:message "Every order must be assigned to exactly one operator (it must appear in exactly one operator_order_lists entry)." ;
] .
```

**Pattern matching** — `sh:pattern` is technically a property constraint
(not SPARQL), so it's within the letter of the v1 scope, but it's not used
anywhere in the shipped shapes and its cost on real data hasn't been
measured. Benchmark before adopting it widely:
```turtle
sh:property [
    sh:path msws:hasBatchCode ;
    sh:datatype xsd:string ;
    sh:pattern "^[A-Z]{2}-[0-9]{4}$" ;
    sh:message "Batch code must match the pattern XX-9999." ;
] .
```

**Whatever points at X must itself be well-formed** — `sh:targetSubjectsOf`
targets every subject of a property, typed or not, which makes it the tool
for references whose *source* may be missing from the event. This is the
shipped fix for replenishments whose `order_id` names an order that no
operator's list contains (spec-conformance R4):
```turtle
shp:WaitingTaskShape a sh:NodeShape ;
    sh:targetSubjectsOf msws:waitsForTask ;
    sh:nodeKind sh:IRI ;
    sh:class msws:FillingTask ;
    sh:message "A replenishment's order_id must name an order assigned to an operator in the same schedule: whatever waits for a replenish task must be a filling task of this schedule." .
```
(The output contract would also reject the untyped node; the shape adds the
domain-specific explanation an operator actually needs.)

**A whole new node shape** for a class not covered yet — every shape file
targets classes with `sh:targetClass`, and every one should carry
`sh:nodeKind sh:IRI` at the node level too, not just on object properties:
```turtle
shp:ReplenishTaskShape a sh:NodeShape ;
    sh:targetClass msws:ReplenishTask ;
    sh:nodeKind sh:IRI ;
    sh:property [ ... ] ;
    sh:property [ ... ] .
```

## Severity: a warning still quarantines

SHACL defines a graph as conformant only if validation produces **no
results at all**, whatever their `sh:severity`. A shape marked
`sh:severity sh:Warning` or `sh:Info` therefore still sends the record to
the dead-letter topic. There is no "publish with warnings" path in v1 —
express only constraints you mean as hard requirements.

## Writing `sh:message`

The message you write here is what ends up in the dead-letter envelope's
`validationReport` and in the pipeline's own log line (S9,
[docs/runbooks/dead-letter-replay.md](runbooks/dead-letter-replay.md)) — it
is read by a human trying to decide whether to fix the producer or fix the
shape. Write it as an instruction, not a restatement of the constraint:

- Good: `"A drawer can only be replenished with the box type the schedule assigns to it (drawer_box_mapping)."`
  — names the source field to look at.
- Not useful: `"hasPackagingBox violates minCount"`

## Testing a new or changed shape

1. Add (or update) a **conformant** fixture and a **deliberately
   non-conformant** one under `artefacts/tests/<domain>/`, mirroring
   `valid-schedule.json` / `invalid-schedule.json`.
2. Extend or add a test following `ManufacturingCaseTest`'s pattern:
   ```java
   ValidationOutcome outcome = ShapeValidator.load(shapesPath, TestArtefacts.namespaces()).validate(mapped);
   assertThat(outcome.conforms()).isFalse();
   assertThat(outcome.summary()).contains("<the specific thing that should fail>");
   ```
   Asserting on the *specific* violated constraint (not just "it failed") is
   what catches the shape enforcing the wrong thing for the right-looking
   reason.
3. Run the full suite:
   ```bash
   docker run --rm -v "$PWD":/repo -w /repo/pipeline maven:3.9-eclipse-temurin-21 mvn -B test
   ```
4. If the change is to a hot property (touched by most messages) or adds a
   more expensive constraint kind, re-run the benchmark
   ([docs/benchmarks/](benchmarks/)) and compare against the last report for
   that route.
5. Bump `shapesVersion` in `artefacts/manifest.yaml`.

## Common mistakes

- **Requiring a property the mapping doesn't emit.** Check the mapping
  first — see [What a shape is checking](#what-a-shape-is-checking-and-what-it-isnt)
  above.
- **Forgetting `sh:nodeKind sh:IRI` on an object property.** Without it, a
  shape can't tell a blank node from a proper reference — it'll pass
  something S7 says should never exist.
- **Targeting the wrong class.** `sh:targetClass` must match a `@type` the
  mapping actually assigns via `[a, msws:SomeClass]`. A class the ontology
  doesn't declare is caught at startup; a *declared but wrong* class is not —
  SHACL doesn't error on a target with zero instances, it just has nothing
  to check. The golden-file test (`valid-schedule.expected.ttl`) plus a
  deliberately bad fixture that must fail are what catch this.
- **Relying on `sh:targetClass` for references.** A node that is only ever
  *referenced*, never typed, is invisible to class-targeted shapes; use
  `sh:targetSubjectsOf` / `sh:targetObjectsOf` (see the cookbook).
- **One shape file per domain growing unreadable.** Split by sub-domain
  (`shapes/msws/fbk-solution.shapes.ttl`, `shapes/msws/inventory.shapes.ttl`, …)
  the same way mappings are split, rather than one file for an entire
  ontology's worth of shapes.

## Governance

Shapes are TTS-led, co-reviewed (spec Q4) — see
[CONTRIBUTING.md](../CONTRIBUTING.md#who-owns-what-spec-51-q10). If you're
UNP proposing a shape change, get a TTS review before merge, even for a
change that looks purely mechanical (tightening a cardinality bound still
requires ontology-level judgment about whether that property is truly
always present).
