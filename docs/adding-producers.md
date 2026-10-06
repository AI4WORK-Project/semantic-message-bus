<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Adding a producer

For a team that owns a Kafka topic and wants it semantically enriched — not
for building a consumer of an already-enriched topic (that's
[adding-consumers.md](adding-consumers.md)), and not the step-by-step
technical mechanics of registering the route (that's
[GUIDE.md §3.3](GUIDE.md#33-adding-a-whole-new-source-topic--domain), which
this document leads into).

## The one thing to understand before anything else

**Onboarding your topic changes nothing about it or its existing consumers**
(spec S14). You keep producing exactly what you produce today, in whatever
format you already use, at whatever rate you already run. The semantic layer
reads your topic as an additional, independent consumer — it doesn't
intercept, transform, or gate your traffic, and nothing about it can break
an existing consumer of your topic. If a change to *your* payload is ever
needed, it's a separate, explicit conversation (see
[Payload shape considerations](#payload-shape-considerations-non-binding) below)
— never a silent requirement.

## What you need to bring

1. **The topic name**, and whether it's already receiving traffic in a real
   environment (dev/staging/prod) or is still being designed.
2. **Your published schema, and sample payloads** — a machine-readable
   schema (JSON Schema or equivalent) of what the topic really carries, plus
   several samples covering the range of shapes your topic actually
   produces: a typical message, and anything unusual (optional fields
   present vs. absent, edge-case values, the largest/smallest event you
   expect). The manufacturing route's fixtures
   (`artefacts/tests/manufacturing/`) are the template: one conformant
   sample, one that's deliberately broken in a documented way, all valid
   against the producer's own schema. See
   [Publish your real schema](#publish-your-real-schema-and-add-a-contract-check)
   for why the schema matters more than a description in a specification.
3. **A description of the fields** — what each one means, its unit/format
   (is `due_date` local time or UTC? is `width` millimetres?), and which
   fields are stable identifiers (see below) versus derived/optional data.
4. **A rough volume estimate** — messages/sec, typical and peak, even if
   approximate. This feeds the P2 benchmark
   ([docs/benchmarks/](benchmarks/)) that decides whether the mapping/shapes
   for your domain need attention before going live.
5. **Someone who can answer ontology questions about your domain** — either
   you already have TTS-side context, or this kicks off that conversation.

## The process

1. **Ontology check (TTS).** Does a class/property already exist in the
   ontology for the entities your payload describes? If not, TTS extends
   the ontology — this repository's `artefacts/ontologies/` is currently a
   **placeholder** (see [findings.md](findings.md) F3), so today this step
   also means confirming placeholder terms or adding new placeholder ones,
   pending the real deliverable.
2. **Mapping authored (co-authored: TTS + you/UNP).** A YARRRML file mapping
   your payload's fields to the ontology, following
   [GUIDE.md §3.2](GUIDE.md#32-mapping-a-new-source-field). You're the
   domain expert on your own payload; TTS is the domain expert on the
   ontology — most mappings need both.
3. **Shapes authored (TTS-led, co-reviewed, Q4).** SHACL constraints for
   what a conformant message from your topic must look like.
4. **Route registered** in `artefacts/routing.yaml`
   ([GUIDE.md §3.3](GUIDE.md#33-adding-a-whole-new-source-topic--domain)) —
   this is the only step that changes what the pipeline actually does; steps
   1–3 alone touch nothing live.
5. **Tested** against your sample payloads (`artefacts/tests/<domain>/`),
   including at least one that should fail validation, so the dead-letter
   path is exercised too — not just the happy path.
6. **Benchmarked** if your volume estimate is non-trivial or your payload is
   larger/more complex than the manufacturing case — see
   [docs/benchmarks/](benchmarks/) for the tool and the existing report for
   the format.
7. **Topics provisioned** — the route's source, semantic and dead-letter
   topics must exist, with explicit retention, *before* the new pipeline
   version is rolled out: the layer never creates topics and refuses to start
   if one is missing (spec §7). Give the semantic topic the same partition
   count as your source topic if you want per-key ordering preserved end to
   end.
8. **Deployed** — `artefacts/manifest.yaml` bumped, image/ConfigMap rolled
   out (S10). At startup the pipeline also checks that every ontology term
   your mapping and shapes use is declared in the ontologies — a typo stops
   the deployment rather than producing silently unvalidated output. Your topic starts being read from the moment the new route
   config reaches a running pipeline instance; nothing on your side changes
   at this point either.

## Payload shape considerations (non-binding)

None of this is a requirement — your topic works as-is, per the
non-invasiveness guarantee above. But some payload shapes make mapping
significantly easier, and one shape actively defeats it:

- **Prefer arrays of objects over object-keyed maps** for anything you
  expect to be mapped to individuals. `artefacts/mappings/` uses JSONPath,
  which iterates arrays naturally but **cannot iterate a JSON object's own
  keys as values**. The manufacturing example in SEM-01 Annex A gave
  `operator_order_lists` as `{"op_1": [15, 16]}`, and the operator→order
  assignment was unmappable because of exactly this shape
  ([findings.md](findings.md) F1). FBK's real scheduler output uses the array
  form, `[{"operator": 0, "orders": [{"id": 15, "box": "A"}, ...]}]`, and
  that maps cleanly: `sws:assignedTo` is now populated for every filling task.
- **Don't encode meaning by position.** JSONPath references in RML see
  values, never array indices, so anything whose meaning depends on where it
  sits is not recoverable ([findings.md](findings.md) F9):
  - *columnar arrays* — FBK's `orders: {"order": [15, 16], "date": [...], "item": [...]}`
    describes order *i* across parallel arrays, which cannot be zipped back
    into one order's date, item and dimensions;
  - *list order as data* — the order of an operator's `orders` list is their
    work sequence, and an unkeyed integer array such as `box_constructions`
    has no key at all.

  Emit one object per entity (`[{"order": 15, "date": ..., "item": ...}]`)
  and an explicit `position` field where sequence matters.
- **Give entities a stable identifier field** if you want them to become
  individuals with a durable identity (S7) — an order id, a task id, a
  device serial number. Without one, the mapping has to derive an IRI from
  whatever combination of fields is available, which is more fragile to a
  later, innocuous-looking field reordering or type change.
- **Keep field types consistent across messages** — if `due_date` is
  sometimes a full ISO datetime and sometimes just a date, the mapping (and
  the SHACL `sh:datatype` constraint checking it) has to pick one, and the
  other shape will be quarantined to the dead-letter topic as non-conformant
  rather than silently coerced.
- **Document units and formats explicitly** — SHACL can check that a value
  is *an* `xsd:integer`, not that it's millimetres rather than centimetres.
  Get this into the field description in step 1 above so the mapping and
  the ontology property definition agree with reality.

None of this blocks onboarding — a payload that doesn't follow these can
still be mapped, sometimes with more mapping effort (or, as with FBK's
columnar `orders`, with a documented gap rather than a mapping at all)
rather than a rejection.

## Publish your real schema and add a contract check

The manufacturing route was first written against the payload in SEM-01
Annex A, which turned out not to be what the scheduler emits: the old
mapping would have dead-lettered every real message
([findings.md](findings.md) F8). The fix was not a better description in a
document but a check against the producer's own artefacts:

- **Publish the schema** of what you actually emit, in your repository,
  next to the code that produces it, with at least one real example output.
- **Add a contract check** for your route, modelled on
  [`tools/check-fbk-contract.sh`](../tools/check-fbk-contract.sh): it
  validates every fixture under `artefacts/tests/<domain>/` against your
  schema at a pinned commit, runs your own example output through the
  mapping and shapes, and reports when your `main` has moved past the pin.
  It runs in CI (job `fbk-contract`); see
  [testing/fbk-contract.md](testing/fbk-contract.md).
- **Change the schema before the payload.** A schema change is then a
  visible diff someone reviews, instead of a wave of dead letters.

## Headers on your records

Your record headers pass through to the semantic and dead-letter records
unchanged (useful for tracing — `traceparent` etc.), **except** anything in
the `ai4work.*` namespace, which is reserved for the pipeline's own
provenance and version headers and is never inherited.

## What you get once it's live

Your topic, completely unchanged, plus a new semantic topic other teams can
build on without needing to understand your payload's native format — see
[adding-consumers.md](adding-consumers.md) for what that looks like from
their side. You can also consume your own semantic topic if it's useful —
it's just another Kafka topic once it exists.
