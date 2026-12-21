<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Operator & extension guide

Practical, task-oriented guide to the AI4Work semantic bus: how to **run**
it, how to **use** it as a producer/consumer, and how to **extend** it —
adding SHACL constraints, new mapped fields, and entire new source topics.

For the design rationale behind any of this, see
[docs/SEM-01_Kafka_Semantic_Enhancement_spec.md](SEM-01_Kafka_Semantic_Enhancement_spec.md)
(the spec), [docs/adr/0001-rml-shacl-jsonld.md](adr/0001-rml-shacl-jsonld.md)
(why this stack) and [docs/findings.md](findings.md) (known gaps). The
top-level [README.md](../README.md) has the short version of everything
below; this document goes deeper on each part.

---

## 1. Running it

### 1.1 Prerequisites

Everything builds and runs in Docker — no local JDK/Maven required. You need:
Docker, and `helm` only if you're touching the chart.

### 1.2 Local dev stack (fastest way to see it work)

```bash
docker compose up --build -d
```

This starts a single-node Kafka broker, a one-shot `topics` service that
provisions the three topics the shipped route needs, and the pipeline (see
[docker-compose.yml](../docker-compose.yml)). The pipeline never creates
topics — spec §7 wants them provisioned deliberately, with explicit retention
— and **refuses to start** if one is missing (see §1.5), so the compose file
starts it only after `topics` has completed.

For the full automated end-to-end suite against a real broker, use
`./e2e/run-e2e.sh` instead ([testing/E2E-TEST-PLAN.md](testing/E2E-TEST-PLAN.md)).

Confirm it's alive and see which artefact versions and routes it loaded:

```bash
curl localhost:8080/artefacts
```

```json
{
  "pipelineVersion": "dev",
  "state": "RUNNING",
  "artefacts": { "artefactsVersion": "0.4.0", "ontologyVersion": "0.2.0-placeholder", ... },
  "routes": [ { "id": "manufacturing-schedule", "enabled": true, "sourceTopic": "mfg.schedule.output", ... } ]
}
```

### 1.3 Building without running

```bash
# Compile YARRRML -> RML (only needed after editing a .yarrrml.yml)
./tools/compile-mappings.sh

# Unit + integration tests (mapping, routing registry, full topology)
docker run --rm -v "$PWD":/repo -w /repo/pipeline maven:3.9-eclipse-temurin-21 mvn -B test

# Shaded application jar
docker run --rm -v "$PWD":/repo -w /repo/pipeline maven:3.9-eclipse-temurin-21 mvn -B -DskipTests package

# Runtime container image (bakes in artefacts/ at the pinned manifest version)
docker build -t ai4work/semantic-bus-pipeline:dev .
```

### 1.4 Configuration

All runtime config is environment variables, prefixed `SEMBUS_` (see
[PipelineConfig.java](../pipeline/src/main/java/eu/ai4work/semantic/config/PipelineConfig.java)):

| Variable | Default | Meaning |
|---|---|---|
| `SEMBUS_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka cluster |
| `SEMBUS_ARTEFACTS_DIR` | `/artefacts` | Where routing.yaml/manifest.yaml/mappings/shapes live |
| `SEMBUS_APPLICATION_ID` | `ai4work-semantic-bus` | Kafka Streams application/group id |
| `SEMBUS_AUTO_OFFSET_RESET` | `latest` | `earliest` is useful for local testing |
| `SEMBUS_STREAM_THREADS` | `1` | Keep ≤ partition count of the busiest source topic (spec §7) |
| `SEMBUS_PROCESSING_GUARANTEE` | `at_least_once` | Sufficient by design (S7/§8.3); `exactly_once_v2` costs throughput |
| `SEMBUS_ADMIN_PORT` | `8080` | Health/metrics/artefacts HTTP server |
| `SEMBUS_JSONLD_PRETTY` | `true` | Set `false` in production to halve record size (Helm already does) |
| `SEMBUS_MAX_RECORD_BYTES` | `1000000` | Largest record the pipeline produces; larger JSON-LD is dead-lettered with the size in the reason, envelopes degrade to fit (findings F11). Raise only together with the topics' `max.message.bytes` |
| `SEMBUS_ENABLE_ROUTES` | (empty) | Comma-separated ids of routes to switch on in addition to those `enabled` in `routing.yaml`, e.g. `agriculture-box-transport`. An unknown id stops the start-up |
| `SEMBUS_VERIFY_TOPICS` | `true` | Refuse to start unless every source/semantic/dead-letter topic of the enabled routes exists (§1.5) |
| `SEMBUS_TOPIC_VERIFY_TIMEOUT_SECONDS` | `30` | How long that check waits for the broker |
| `SEMBUS_KAFKA_PROPERTIES_FILE`, `SEMBUS_KAFKA_<PROPERTY>` | — | Any Kafka client property (security, tuning), e.g. `SEMBUS_KAFKA_SECURITY_PROTOCOL=SASL_SSL` → `security.protocol` — see [PRODUCTION.md §2](PRODUCTION.md) |

### 1.5 What makes the pipeline refuse to start

Configuration and artefact problems are deployment failures, not runtime
surprises. At startup, before consuming anything, the pipeline checks — and
exits non-zero, naming the problem, if any fails:

1. `routing.yaml` is well formed: unique route ids, no source topic claimed
   twice, no route writing to its own source, semantic and dead-letter topics
   distinct, no route consuming another route's output, all referenced files
   present.
2. `manifest.yaml` pins versions and the S8 namespaces (instance and
   vocabulary namespaces, which must not overlap).
3. **Artefact consistency (S10/S13):** every ontology's `owl:versionInfo`
   equals `manifest.ontologyVersion`, and every class/property in a
   vocabulary namespace used by a mapping or shape is declared in the
   ontologies. A renamed or misspelt term stops the deployment here.
4. Every route's mapping, shapes and context load and parse.
5. Every topic the enabled routes use exists (unless `SEMBUS_VERIFY_TOPICS=false`).
6. Every id in `SEMBUS_ENABLE_ROUTES` names a route in `routing.yaml`.

End-to-end scenarios E2E-F1 and E2E-F2 exercise the last two against a real broker.

### 1.6 Deploying to Kubernetes

```bash
helm install semantic-bus deploy/helm/semantic-bus \
  --set image.repository=<registry>/ai4work/semantic-bus-pipeline \
  --set image.tag=<version> \
  --set kafka.bootstrapServers=<cluster-bootstrap>:9092
```

See [values.yaml](../deploy/helm/semantic-bus/values.yaml) for every knob,
including the `artefacts.source: configMap` mode for redeploying artefacts
without rebuilding the image.

---

## 2. Using it

### 2.1 What you get on the semantic topic

For each route, conformant messages appear on `semanticTopic` as JSON-LD:
an `@context`, and an `@graph` array of typed nodes, each with an `@id`.
Nodes and their properties are in a fixed canonical order (sorted by `@id`,
keys sorted with `@id`/`@type` first) — reprocessing the same source record
always produces byte-identical output (spec §8.3), so don't rely on message
order matching source-array order.

Every record — semantic or dead-letter — carries these headers
([SemanticHeaders.java](../pipeline/src/main/java/eu/ai4work/semantic/model/SemanticHeaders.java)):

| Header | Example | Purpose |
|---|---|---|
| `ai4work.route.id` | `manufacturing-schedule` | Which routing-registry entry produced this |
| `ai4work.ontology.version` | `0.2.0-placeholder` | Lets consumers handle a mixed-version window during rollout (S11) |
| `ai4work.mapping.version` / `.shapes.version` | `0.2.0` / `0.4.0` | Same, per artefact |
| `ai4work.pipeline.version` | `0.1.0` | Release that produced the record |
| `ai4work.source.topic` / `.partition` / `.offset` | `mfg.schedule.output` / `0` / `42` | Exact provenance back to the original record |

The message **key** is the source record's key, unchanged, so partitioning
and per-key ordering are preserved.

### 2.2 What you get on the dead-letter topic

Every non-conformant message lands on `deadLetterTopic` (default
`semantic.dead-letter`, shared across routes unless a route overrides it)
with two extra headers, `ai4work.failure.stage` (`mapping` or `validation`)
and `ai4work.failure.reason` (a short summary), and a JSON envelope body
(schema `ai4work.semantic.dead-letter/v2`) containing:

- `originalPayload` — the source bytes **verbatim**, as a string
  (`originalPayloadEncoding: "utf-8"`), or `originalPayloadBase64` when they
  are not valid UTF-8. Never re-parsed, so a replay is byte-exact.
- `mappedJsonLd` — present whenever mapping succeeded (every `validation`
  failure).
- `validationReport` — the full SHACL report, in Turtle, naming exactly
  which node/property/constraint failed and why. It covers both the route's
  shapes and the route-independent output contract (every node typed, S8
  namespaces — see [semantic-validations.md](semantic-validations.md)).

A `mapping` failure means the record could not become a JSON-LD document at
all (unparseable payload, RML failure, blank node, serialization error, or a
document larger than `SEMBUS_MAX_RECORD_BYTES`); a `validation` failure
means it did, but the result is not conformant.

The envelope itself never exceeds `SEMBUS_MAX_RECORD_BYTES`: when it would,
it drops `mappedJsonLd` first, then truncates `validationReport`, and only as
a last resort omits the original payload, pointing at the source
topic/partition/offset instead (`originalPayloadEncoding: "omitted"`). Every
omission is recorded in the envelope (`mappedJsonLdOmitted`,
`validationReportTruncated`, `originalPayloadOmitted`;
[findings.md](findings.md) F11).

Walk through investigating and replaying one in
[docs/runbooks/dead-letter-replay.md](runbooks/dead-letter-replay.md).

### 2.3 Producing a test message by hand

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic mfg.schedule.output \
  < <(tr -d '\n' < artefacts/tests/manufacturing/valid-schedule.json)
```

(`tr -d '\n'` matters: the console producer treats each line as a separate
record, so a pretty-printed JSON file must be flattened to one line first.)

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic mfg.schedule.output.semantic \
  --from-beginning --property print.headers=true
```

### 2.4 Observability

- `GET /healthz`, `GET /readyz` — liveness/readiness (state-based).
- `GET /metrics` — Prometheus text format, per `route` (spec §8.4):
  `sembus_records_consumed_total`, `sembus_records_mapped_total`,
  `sembus_records_validated_total`, `sembus_records_published_total`,
  `sembus_records_dead_lettered_total` (also tagged `stage`);
  `sembus_mapping_duration_seconds`, `sembus_serialization_duration_seconds`,
  `sembus_validation_duration_seconds` (p50/p95/p99); and a
  `sembus_build_info` gauge carrying the artefact versions as labels.
  Stage-2 latency is mapping + serialization.
- `GET /artefacts` — pinned versions and the full routing table, including
  disabled routes.

---

## 3. Extending it

Two kinds of change, in increasing order of scope: **tightening or adding a
constraint** to a shape that already exists, and **adding a whole new mapped
field, domain, or source topic**. Neither ever touches Java code — that's
the point of S3/S14: mapping and validation are data, not logic.

Onboarding an entirely new producer or building a consumer of the output
are their own audiences with their own concerns beyond what's here — see
[docs/adding-producers.md](adding-producers.md) and
[docs/adding-consumers.md](adding-consumers.md).

### 3.1 Adding or tightening a SHACL constraint

See [docs/semantic-validations.md](semantic-validations.md) for the full
constraint cookbook (numeric ranges, enums, patterns, testing discipline)
beyond the quick recipe below.

Constraints live in `artefacts/shapes/<domain>/<name>.shapes.ttl`, one
`sh:NodeShape` per ontology class, targeted with `sh:targetClass`. v1 scope
is deliberately narrow — **cardinality, datatype, value ranges and
class membership** (spec §8.1, Q4), in SHACL Core only: no `sh:sparql`
constraints, because shapes run on the hot path, once per message. Rules
that relate two nodes are still possible in SHACL Core (`sh:equals` on a
sequence path, `sh:or`); the shipped shapes use both — see
[semantic-validations.md](semantic-validations.md#the-shipped-manufacturing-shapes).

**Example — require `msws:hasOrderID` to be positive**, on top of the
existing type/cardinality check in
[artefacts/shapes/msws/fbk-solution.shapes.ttl](../artefacts/shapes/msws/fbk-solution.shapes.ttl):

```turtle
shp:PackagingOrderShape a sh:NodeShape ;
    sh:targetClass msws:PackagingOrder ;
    sh:nodeKind sh:IRI ;
    sh:property [
        sh:path msws:hasOrderID ;
        sh:datatype xsd:integer ;
        sh:minCount 1 ; sh:maxCount 1 ;
        sh:minExclusive 0 ;                                               # <-- added
        sh:message "A packaging order must carry exactly one positive xsd:integer order id." ; # <-- updated
    ] ;
    sh:property [
        sh:path msws:hasPackagingBox ;
        ...                                  # unchanged
    ] .
```

**Example — add a brand-new constrained property** to an existing shape
(say, MSWS grows `msws:hasPriority` on `PackagingOrder` with values 1–5):

```turtle
shp:PackagingOrderShape a sh:NodeShape ;
    sh:targetClass msws:PackagingOrder ;
    ...
    sh:property [
        sh:path msws:hasPriority ;
        sh:datatype xsd:integer ;
        sh:minCount 1 ; sh:maxCount 1 ;
        sh:minInclusive 1 ; sh:maxInclusive 5 ;
        sh:message "Priority must be an integer between 1 and 5." ;
    ] .
```

Remember: a new required property is useless until the mapping actually
populates it (§3.2) — SHACL only checks what the graph contains, it doesn't
pull data from the source payload. And it must be declared in the ontology
under `artefacts/ontologies/` first: the pipeline refuses to start when a
shape uses an undeclared term (§1.5).

**Verify the change:**

```bash
docker run --rm -v "$PWD":/repo -w /repo/pipeline maven:3.9-eclipse-temurin-21 mvn -B test
```

`ManufacturingCaseTest` re-validates the sample payloads against whatever is
in `artefacts/shapes/` on every run — no test code needs to change for a
shape edit alone, but it's worth adding a new bad-payload fixture under
`artefacts/tests/manufacturing/` that specifically exercises the new
constraint, so a future accidental relaxation gets caught.

Bump `shapesVersion` in [artefacts/manifest.yaml](../artefacts/manifest.yaml)
before releasing — that's what travels in `ai4work.shapes.version` and lets
consumers detect they're on stricter/looser validation than before (S10/S11).

### 3.2 Mapping a new source field

Mappings are RML, authored in YARRRML, under
`artefacts/mappings/<domain>/<name>.yarrrml.yml`. Each top-level key is one
triples map: a JSONPath `iterator` over the source payload, a subject
template (`s:`), and a list of predicate/object pairs (`po:`).

**Example — the scheduler adds an `assigned_line` field to each entry of an
operator's `orders` list** (`{"id": 15, "box": "A", "assigned_line": "L2"}`),
and MSWS gains `msws:onLine` for it:

1. Add the ontology property (in the real `msws.ttl`, once TTS delivers it;
   in the placeholder subset under `artefacts/ontologies/`, for now — see
   [findings.md](findings.md) F3).
2. Extend the `order` mapping in
   [fbk-solution.yarrrml.yml](../artefacts/mappings/msws/fbk-solution.yarrrml.yml):

   ```yaml
     order:
       sources:
         - access: mfg-schedule-output
           referenceFormulation: jsonpath
           iterator: "$.operator_order_lists[*].orders[*]"
       s: https://data.ai4work.eu/order/$(id)
       po:
         - [a, msws:PackagingOrder]
         - [msws:hasOrderID, $(id), xsd:integer]
         - [msws:hasPackagingBox, https://data.ai4work.eu/boxtype/$(box)~iri]
         - [msws:onLine, $(assigned_line)]          # <-- added (string literal)
   ```

   Use `~iri` on the object when linking to another individual (as
   `hasPackagingBox` does); omit it for a literal.

   The field has to arrive *inside* a record the iterator visits. A value
   that only exists by position — for example the columnar
   `orders: {"date": [...], "order": [...]}` arrays, or the order of an
   operator's list — cannot be joined to its order in RML
   ([findings.md](findings.md) F9); ask the producer for a keyed form instead.

3. **Recompile RML from YARRRML** — this is the step people forget, and CI
   catches it if you don't:

   ```bash
   ./tools/compile-mappings.sh
   ```

   The pipeline loads `fbk-solution.rml.ttl`, never the `.yarrrml.yml` directly;
   the routing registry's `mapping:` entry resolves a `.yarrrml.yml`
   reference to its compiled sibling automatically
   ([RoutingRegistry.resolveMapping](../pipeline/src/main/java/eu/ai4work/semantic/routing/RoutingRegistry.java)),
   but only the committed `.rml.ttl` is ever read at runtime.

4. Add or update a SHACL property constraint for the new field if it should
   be required (§3.1), and a sample payload under `artefacts/tests/` that
   exercises it. Manufacturing fixtures must stay valid against FBK's JSON
   Schema: a field the scheduler does not emit yet fails
   `tools/check-fbk-contract.sh` ([testing/fbk-contract.md](testing/fbk-contract.md)).
   Update the golden `valid-schedule.expected.ttl` in the same change.
5. Bump `mappingsVersion` (and `ontologyVersion` if you touched the
   placeholder ontology) in `artefacts/manifest.yaml`.

**IRI discipline (S7/S8) applies to every new mapping edit:**
- Every new individual needs a **subject-map template derived from message
  content** — never a blank node, never a random/generated id. Reprocessing
  the same message must mint the same IRI.
- Use the `d:` (instance/data) namespace for individuals and the `msws:`/
  `sws:` (vocabulary) namespace only for classes and properties — never mix
  the two.

### 3.3 Adding a whole new source topic / domain

This is the full onboarding flow (spec §4.2), and it's entirely additive —
nothing about an existing route changes.

1. **Author the mapping and shapes** for the new domain, e.g.
   `artefacts/mappings/logistics/dispatch.yarrrml.yml` and
   `artefacts/shapes/logistics/dispatch.shapes.ttl`, following the patterns
   in §3.1–3.2.
2. **Compile:** `./tools/compile-mappings.sh`.
3. **Register the route** in
   [artefacts/routing.yaml](../artefacts/routing.yaml):

   ```yaml
     - id: logistics-dispatch
       description: Logistics dispatch events mapped to LSWS
       sourceTopic: logistics.dispatch.output
       mapping: mappings/logistics/dispatch.yarrrml.yml
       shapes: shapes/logistics/dispatch.shapes.ttl
       semanticTopic: logistics.dispatch.output.semantic
       deadLetterTopic: semantic.dead-letter   # or a dedicated one
       enabled: true
   ```

   The registry loader rejects the change outright if: the id or source
   topic is already claimed by another enabled route, the route would write
   back to its own source topic, its semantic and dead-letter topics are the
   same, it consumes another route's output topic, or the mapping/shapes/
   context files don't exist — so a typo fails at startup, not silently at
   runtime. Every vocabulary term the new mapping and shapes use must also
   be declared in `artefacts/ontologies/` (§1.5), and the route's three
   topics must be provisioned before the new version is deployed.

4. **Add sample payloads** under `artefacts/tests/logistics/` and a test
   class mirroring `ManufacturingCaseTest`/`RoutingRegistryTest` — the new
   route is automatically picked up by `SemanticTopologyBuilderTest`-style
   end-to-end tests once it's in `routing.yaml`, since those load the real
   registry.
5. **Bump the manifest**, rebuild the image, redeploy (S10 — versioned
   redeployment, never hot reload; see
   [docs/adr/0001-rml-shacl-jsonld.md](adr/0001-rml-shacl-jsonld.md) for why
   artefacts are loaded once at startup and never re-read).
6. **Create the three topics** (`sourceTopic`, `semanticTopic`,
   `deadLetterTopic` if new) on the cluster with appropriate retention/ACLs
   before the new pipeline version rolls out.

Nothing about steps 1–5 requires touching `pipeline/src/main/java` — the
processor, topology builder, and admin server all read the routing registry
generically and instantiate one `RouteArtefacts` per route.

### 3.4 When you *do* need to touch Java

Only two situations should require code changes, and both are visible in
[docs/findings.md](findings.md):

- **A JSONPath/RML expressiveness gap** (e.g. F9 — values that carry
  meaning only by array position; F1 was the other classic, a JSON object's
  own keys). Fix at the payload level if you can (ask the producer to change
  shape — F1 went away because FBK's real contract uses the array form), not
  by adding procedural mapping logic — that's exactly the heuristic-mapper
  failure mode S3 replaced.
- **A new logical-source format** (e.g. the source topic starts emitting
  Avro instead of JSON — see spec Q12). That's a new
  `LogicalSourceResolver` wired into
  [RmlMappingEngine](../pipeline/src/main/java/eu/ai4work/semantic/mapping/RmlMappingEngine.java),
  not a per-mapping change.

If you find yourself writing a payload-specific `if` anywhere in
`pipeline/src/main/java`, stop — that almost certainly belongs in a mapping
or shape file instead.
