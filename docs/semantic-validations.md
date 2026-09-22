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

## v1 scope: three constraint kinds, deliberately

Spec §8.1 restricts v1 to **cardinality, datatype, and class membership**
— no `sh:sparql` constraints. This isn't a permanent ban, but it is a
default you should not casually cross:

| Constraint kind | SHACL vocabulary | Example |
|---|---|---|
| Cardinality | `sh:minCount`, `sh:maxCount` | "exactly one due date" |
| Datatype | `sh:datatype` | "must be `xsd:dateTime`" |
| Class membership | `sh:class` + `sh:nodeKind sh:IRI` | "must reference a `msws:PackagingBoxType` individual, by IRI" |

The [P2 benchmark](benchmarks/) confirms this scope is cheap on real
shapes: Jena's SHACL validation was the **fastest** of the three pipeline
stages measured, 60× cheaper than JSON-LD serialization at p50. That's
evidence for *this specific shape set at this scope* — it is not a blanket
license to add arbitrary SPARQL-based constraints without re-measuring.
**If you add a `sh:sparql` constraint, re-run `tools/run-benchmark.sh`
before merging** and note the before/after in a new report under
`docs/benchmarks/`.

## Constraint cookbook

All examples below are excerpted from or modeled on
[`artefacts/shapes/msws/schedule.shapes.ttl`](../artefacts/shapes/msws/schedule.shapes.ttl)
— copy the real file's prefixes, not these snippets in isolation.
Some examples use **illustrative properties** (`msws:hasPriority`,
`msws:hasStatus`, `msws:hasBatchCode`) that the ontology does not declare:
declare a property in `artefacts/ontologies/` (and populate it in the
mapping) before a shape uses it, or the pipeline refuses to start.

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
    sh:message "A packaging order must reference exactly one packaging box type typed in the same event." ;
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
    sh:path msws:hasStatus ;
    sh:in ("scheduled" "in-progress" "completed" "cancelled") ;
    sh:minCount 1 ; sh:maxCount 1 ;
    sh:message "Status must be one of the four known values." ;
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
shipped fix for replenishments whose `trigger_order_id` names an order the
schedule does not contain (spec-conformance R4):
```turtle
shp:WaitingTaskShape a sh:NodeShape ;
    sh:targetSubjectsOf msws:waitsForTask ;
    sh:nodeKind sh:IRI ;
    sh:class msws:FillingTask ;
    sh:message "A replenishment's trigger_order_id must name an order in the same schedule: whatever waits for a replenish task must be a filling task typed in this event." .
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

- Good: `"A packaging order must reference exactly one packaging box type typed in the same event."`
- Not useful: `"hasPackagingBox violates minCount"`

## Testing a new or changed shape

1. Add (or update) a **conformant** fixture and a **deliberately
   non-conformant** one under `artefacts/tests/<domain>/`, mirroring
   `valid-schedule.json` / `invalid-schedule.json`.
2. Extend or add a test following `ManufacturingCaseTest`'s pattern:
   ```java
   ValidationOutcome outcome = ShapeValidator.load(shapesPath).validate(mapped);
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
  (`shapes/msws/schedule.shapes.ttl`, `shapes/msws/inventory.shapes.ttl`, …)
  the same way mappings are split, rather than one file for an entire
  ontology's worth of shapes.

## Governance

Shapes are TTS-led, co-reviewed (spec Q4) — see
[CONTRIBUTING.md](../CONTRIBUTING.md#who-owns-what-spec-51-q10). If you're
UNP proposing a shape change, get a TTS review before merge, even for a
change that looks purely mechanical (tightening a cardinality bound still
requires ontology-level judgment about whether that property is truly
always present).
