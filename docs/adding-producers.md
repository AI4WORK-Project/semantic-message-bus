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
2. **Sample payloads** — several, covering the range of shapes your topic
   actually produces: a typical message, and anything unusual (optional
   fields present vs. absent, edge-case values, the largest/smallest event
   you expect). The manufacturing route's fixtures
   (`artefacts/tests/manufacturing/`) are the template: one conformant
   sample, one that's deliberately broken in a documented way.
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
  keys as values**. The manufacturing payload's `operator_order_lists`
  (`{"op_1": [15, 16]}`) is the concrete example of this failing — see
  [findings.md](findings.md) F1: the operator→order assignment is currently
  unmappable because of exactly this shape. `[{"operator": "op_1", "orders": [15, 16]}]`
  would have mapped cleanly.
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
still be mapped, sometimes with more mapping effort (or, as in the
`operator_order_lists` case, with a documented gap rather than a mapping at
all) rather than a rejection.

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
