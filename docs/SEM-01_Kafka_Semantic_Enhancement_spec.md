# SEM-01 — Semantic Enhancement of the AI4Work Kafka Message Bus

**Implementation Specification**

| | |
|---|---|
| **Project** | AI4Work (GA 101135990) |
| **Component** | Messaging infrastructure — semantic enrichment layer |
| **Partners** | UNP (platform integration, pipeline implementation) · TTS (ontologies, mappings, shapes) |
| **Status** | v1.0 — consolidated, implementation-ready baseline |
| **Consolidates** | D4.2 chapter *"Data structuring and ontology for AI/robots/humans work sharing"* (TTS proposal) · *D4.2 Technical Analysis & Verification Report v2.0* · design decisions agreed during D4.8 preparation |
| **Reflected in** | D4.8 §2.2.4 (Semantic Enrichment of the Messaging Infrastructure) |
| **Naming note** (added 2026-12) | The component this spec calls the "FBK scheduler" is presented to partners as **Human-aware Task Planning** (FBK's `manufacturing-scheduler` repository). The spec's wording is kept as written. |
| **Last updated** | 18 Sep 2026 |

---

## 1. Purpose and scope

This document aggregates everything agreed about the semantic enhancement of the AI4Work Kafka message bus into a single baseline that a development team can build from. It supersedes the scattered state of the design, which until now lived across the D4.2 TTS chapter (the original proposal), the independent technical analysis of that proposal, and a series of design decisions taken while preparing D4.8. **Where this document and its sources disagree, this document wins.**

In scope: the runtime mechanism that maps messages exchanged between AI4Work components to the project ontologies, validates them, and makes the validated events available to consumers; the governance of the semantic artefacts; and the optional knowledge-graph layer.

Out of scope: the content of the ontologies themselves (SWS, MSWS, CSWS — defined in D4.1 and maintained by TTS); the Kafka cluster itself (already deployed, see D4.7/D4.8 §2.2.4); and any modification to existing producers or consumers.

---

## 2. What the layer does

A dedicated Kafka Streams application sits between the topics that AI4Work components already write to and a new set of topics carrying ontology-aligned events. For each message it consumes, it maps the payload into an ontology-typed JSON-LD document using declarative mapping rules, validates that document against constraints derived from the ontology, and routes it to a semantic topic if it conforms or to a dead-letter topic — with a full validation report attached — if it does not.

The layer therefore provides **two levels of capability**, and the second is optional:

1. **Core (mandatory) — semantic validation.** Everything published to a semantic topic is guaranteed to be ontology-aligned, well-formed, typed, and uniquely identified. Non-conformant data is quarantined with an explanation rather than silently propagated. This level is self-contained and requires no triplestore.
2. **Extension (optional) — knowledge graph.** Validated events are additionally loaded into a triplestore that performs materialisation-based reasoning on insert and exposes a SPARQL endpoint, enabling queries and inference over the accumulated history of all validated events.

Because reasoning was deliberately moved off the streaming path (decision S4), the second level is **detachable by construction**: the core works identically whether or not it is deployed.

**Non-invasiveness is the property that justified this design over the alternatives.** Producers continue to emit their native formats, existing consumers continue to read the original topics unchanged, and the semantic layer is opt-in per topic.

---

## 3. Consolidated decisions log

These are settled. Do not re-litigate during implementation without flagging.

| # | Decision | Origin |
|---|---|---|
| **S1** | Ontological alignment is enforced and exploited **at runtime, at the message-bus level**, rather than treated as a design-time documentation concern | D4.2 |
| **S2** | Of the five candidate strategies (ontology-aligned schemas in a registry; RDF over Kafka; topic-to-class mapping; Kafka Streams semantic pipeline; standalone SHACL validation), the **Kafka Streams semantic pipeline** is adopted. Decisive factor: non-invasiveness to existing components | D4.2 |
| **S3** | The heuristic *OntologyMapper* of the original proposal is replaced by **declarative RML mappings** (authored in YARRRML) executed by an embeddable engine. Eliminates silent semantic mis-mapping by construction | Analysis (Risk 2, HIGH) |
| **S4** | **OWL reasoning is removed from the streaming path.** Inference happens at insertion time in a triplestore, off the latency-critical path | Analysis (Risk 1, HIGH) |
| **S5** | The knowledge-graph layer is **optional and detachable**; the validation mechanism is the mandatory core. It is deployed if and when pilots identify concrete uses for cross-event querying and inference | D4.8 design session |
| **S6** | **JSON-LD** is the message format on the semantic topics (debuggable; binary alternatives deferred, see Q14) | D4.2 / Analysis §5.3 |
| **S7** | Every individual receives a **deterministic, replay-stable IRI** minted from message content by RML subject-map templates. **Blank nodes are not permitted** in pipeline output | Analysis (IRI gap, HIGH) |
| **S8** | IRIs are **globally scoped identifiers**, not message-local references. **Vocabulary and instance namespaces are separate** (classes/properties vs. individuals) | D4.8 design session |
| **S9** | Non-conformant messages are routed to a **dead-letter topic with the full SHACL validation report** (Turtle) attached, enabling correction and replay | D4.2 |
| **S10** | Semantic model evolution is handled by **versioned redeployment**, not hot reload. Each pipeline release is pinned to a specific version of the ontology, mappings and shapes — and aligned with the versions of the producing and consuming components, since a model change may alter which messages are accepted | D4.8 design session |
| **S11** | The **ontology version is carried in the message headers**, so consumers can handle mixed-version events during transition periods | D4.2 / design session |
| **S12** | The `ontology.changes` notification topic of the original proposal is **dropped**. Change communication to component owners happens through the project's regular coordination channels, in parallel to the messaging infrastructure | D4.8 design session |
| **S13** | Ontologies (`.ttl`), RML mappings and SHACL shapes are **versioned together in one Git repository** and loaded by the pipeline at deployment | D4.2 (governance) / design session |
| **S14** | **No modification to existing producers or consumers.** Original topics and their current consumers are untouched | D4.2 |
| **S15** | The **manufacturing case** (FBK scheduler output × MSWS ontology) is the first mapping to be authored and benchmarked, and serves as the template for further domains | D4.2 / Analysis §8 |

---

## 4. Architecture

### 4.1 Pipeline stages

A single Kafka Streams application, composed of four logical stages plus an optional sink:

1. **Ingest.** Consume records from the configured source topics in their native format (JSON; Avro where a schema registry is in use — see Q12).
2. **Map.** Transform the record into a JSON-LD document by applying the RML mapping bound to that topic. Field paths are bound explicitly to ontology properties; type discriminators become class assignments; subject-map templates mint the IRIs.
3. **Validate.** Check the JSON-LD document against the SHACL shapes bound to that topic — cardinality, datatypes, value ranges, class membership. The stream branches into conformant and non-conformant.
4. **Publish / quarantine.** Conformant documents go to the semantic topic; non-conformant documents go to the dead-letter topic with the validation report attached.
5. *(Optional)* **Materialise.** A Kafka sink connector loads the semantic topic into the triplestore, which reasons on insert and exposes SPARQL.

Stages 2 and 3 are **stateless and deterministic per record**, which is what allows horizontal scaling by partition and makes the replay story trivial (see §8.3).

### 4.2 Topology and routing

The layer is **opt-in per topic**. A routing registry, versioned alongside the mappings, declares which topics are processed and with which artefacts. Topics absent from the registry are not subscribed at all — so onboarding a new producer is a configuration change, and no existing flow can be disturbed by the layer's presence.

Proposed registry format (`routing.yaml` in the semantic artefacts repository):

```yaml
version: 1
routes:
  - id: manufacturing-schedule
    sourceTopic: mfg.schedule.output
    mapping: mappings/msws/schedule.yarrrml.yml
    shapes:  shapes/msws/schedule.shapes.ttl
    semanticTopic: mfg.schedule.output.semantic
    deadLetterTopic: semantic.dead-letter
    enabled: true
```

Open items on this mechanism: the concrete topic list for v1 (Q2) and whether semantic output is one topic per source or a single shared topic (Q3).

### 4.3 Message contracts

**Semantic topic record.**
- *Key*: the source record's key, unchanged (preserves partitioning and ordering guarantees).
- *Value*: a JSON-LD document (UTF-8), containing an `@context`, and one or more typed nodes each carrying an `@id`.
- *Headers*: see §4.4.

**Dead-letter record.**
- *Key*: the source record's key.
- *Value*: an envelope containing the original payload verbatim, the mapped JSON-LD (when mapping succeeded), the failure stage (`mapping` | `validation`), and the SHACL validation report in Turtle.
- *Headers*: as below, plus the failure reason.

Proposed headers (to confirm — Q5):

| Header | Purpose |
|---|---|
| `ai4work.ontology.version` | Version of the ontology the payload was mapped against (S11) |
| `ai4work.mapping.version` | Version of the RML mapping applied |
| `ai4work.source.topic` / `.partition` / `.offset` | Provenance back to the originating record |
| `ai4work.pipeline.version` | Release of the pipeline that produced the record |

### 4.4 Identity and namespaces

IRIs are the backbone of the whole design, and the single most expensive thing to change later.

- **Two namespaces, kept separate (S8).** A *vocabulary* namespace for classes and properties (owned by the ontologies), and an *instance/data* namespace for individuals produced at runtime. Concrete base URIs are Q1 — they must be fixed before any RDF is produced, and should be under a domain the project controls.
- **Deterministic templates (S7).** Subject maps derive the IRI from message content — for example an order individual from the order identifier, a task individual from the schedule date, operator and order. Reprocessing the same message regenerates the same IRI, so replays and duplicate deliveries converge rather than accumulate.
- **No blank nodes (S7).** Every node the pipeline emits, including nested structures (e.g. a shape or dimension object), is given an explicit IRI. Blank nodes cannot be referenced across messages, deduplicated on replay, or queried by identity.
- **Global scope (S8).** An IRI identifies the same individual in every message, in the triplestore, and in any external system. This is what allows a component's history to accumulate across messages and what makes cross-event reasoning possible at all. Note that IRIs are required to be unique *names*, not necessarily dereferenceable URLs; nothing in the pipeline resolves them over HTTP.

### 4.5 Optional knowledge-graph layer

When deployed (S5), an off-the-shelf Kafka sink connector consumes the semantic topic and writes to the triplestore, which performs rule-based forward-chaining materialisation on insert. Consumers needing low latency continue to read the semantic topic; consumers needing history, inference or cross-event correlation query SPARQL.

Failure isolation is a property of this arrangement: if the triplestore is unavailable, the Kafka topics retain the events (replayable by offset) and the validation path keeps running.

---

## 5. Semantic artefacts and governance

### 5.1 Repository

One Git repository holds the ontologies, the mappings, the shapes and the routing registry, versioned together (S13):

```
/ontologies       sws.ttl, msws.ttl, csws.ttl …        (TTS)
/mappings         <domain>/<source>.yarrrml.yml        (TTS + UNP)
/shapes           <domain>/<source>.shapes.ttl         (TTS)
/routing.yaml     topic → artefact bindings            (UNP)
/tests            sample payloads + expected output    (both)
```

Ownership split to confirm (Q10): TTS leads ontologies and shapes; mappings are co-authored, since they require both ontology knowledge and familiarity with the producer's payload.

### 5.2 Versioning and release

A pipeline release is a pinned combination of ontology version, mapping version, shapes version and pipeline code (S10). Rolling it out is a redeployment, using Kafka Streams' rolling-upgrade support; the ontology version travels in the headers so consumers can cope with a mixed-version window (S11).

Deliberately **not** hot-reloading artefacts at runtime: a mid-stream swap makes it ambiguous which mapping version produced which record (undermining the traceability the layer exists to provide), propagates a broken mapping instantly with no deployment gate, and would need atomic swap semantics across all instances. Ontology change frequency is weeks-to-months; versioned redeployment is the right granularity.

### 5.3 Change communication

No notification topic (S12). When the semantic model changes, component owners are informed through the project's normal coordination channels, and the aligned versions are agreed there before the release is rolled out.

---

## 6. Technology stack

**Core (mandatory)**

| Role | Technology |
|---|---|
| Message bus | Apache Kafka (already deployed) |
| Pipeline runtime | Kafka Streams (JVM application, scaled by partition) |
| Ontologies | SWS / MSWS / CSWS in OWL (`.ttl`), from D4.1 |
| Mapping language | RML, authored in YARRRML |
| Mapping engine | CARML (embedded library; RMLStreamer on Flink is the scale-out fallback, not needed at pilot volumes) |
| Semantic message format | JSON-LD |
| Validation | SHACL, executed by Apache Jena |
| Error handling | Kafka dead-letter topic + Turtle validation report |

**Optional (knowledge-graph layer)**

| Role | Technology |
|---|---|
| Triplestore | Ontotext GraphDB (Free edition sufficient at pilot scale); Apache Jena Fuseki as fully open-source fallback, at the cost of a small custom sink |
| Ingestion | GraphDB Kafka Sink Connector (configuration, not code) |
| Reasoning | Rule-based forward chaining, materialised incrementally on insert |
| Query | SPARQL endpoint |

**Tooling**

| Role | Technology |
|---|---|
| Artefact governance | Git (ontologies + mappings + shapes + routing versioned together) |
| Build & delivery | CI producing a versioned container image; Helm chart for deployment |
| Schema registry | Only if any producer actually uses Avro (Q12) |

The only substantial custom code is the Kafka Streams application that wires the stages together. Mapping, validation and reasoning are performed by existing engines driven by declarative artefacts — which was the entire point of the refinement in S3 and S4.

---

## 7. Deployment

The pipeline is packaged as a Docker container and deployed to the shared Kubernetes integration infrastructure, consistent with the platform integration guidelines (D4.8 §3.1):

- Configuration through environment variables / ConfigMaps; artefacts baked into the image at build time (per S10) or mounted from a versioned ConfigMap.
- Instance count ≤ partition count of the busiest source topic; Kafka Streams assigns partitions across instances automatically.
- Structured JSON logs to the platform's observability layer.
- Topics (`*.semantic`, `semantic.dead-letter`) created with explicit retention (Q7) and ACLs (Q8).
- The optional triplestore, when deployed, runs as a separate workload with its own persistent volume.

---

## 8. Non-functional requirements and operations

### 8.1 Throughput and latency

No targets exist yet (Q6). What is known from the analysis: per-event data graphs in AI4Work are small (single events), which works in favour of Jena's SHACL engine, but published benchmarks put non-trivial shape sets in the hundreds-of-milliseconds range per graph, and incremental validation in Jena is still work in progress. **Benchmarking with the real shapes and representative volumes is mandatory early work**, not a hardening afterthought. Mitigations if needed: restrict shapes to the constraint types actually required (cardinality, datatype, class membership), avoid SPARQL-based constraints in the hot path, and batch validation over micro-windows.

### 8.2 Availability

Multiple pipeline instances (Kafka Streams is horizontally scalable by partition). If the pipeline is down, source topics retain the messages and processing resumes from the committed offsets — the semantic topics simply lag. Consumers that cannot tolerate that lag can fall back to the original topics, which the layer never touches (S14).

### 8.3 Delivery semantics and replay

Because mapping and validation are deterministic and IRIs are content-derived (S7), reprocessing a message produces byte-identical semantics. **At-least-once delivery is therefore sufficient**: duplicates converge on the same individuals rather than creating new ones, both for consumers and in the triplestore. Exactly-once processing may be enabled if downstream consumers demand it, at a throughput cost — it is not required by this design.

Replaying a corrected message from the dead-letter topic is a normal operation: the producer fixes the payload (or TTS fixes the mapping/shapes and the pipeline is redeployed), and the message is re-published to the source topic. Ownership of that loop is Q9.

### 8.4 Observability

The pipeline emits: records consumed, mapped, validated, published and dead-lettered (per route); mapping and validation latency percentiles; and artefact versions in use. These feed the platform's monitoring stack, and the semantic and dead-letter topics themselves are inspectable through the Kafka inspector of the administration and inspection environment (D4.8 §2.2.1) — which makes "why did this message fail validation?" a two-click investigation rather than a log-diving exercise.

---

## 9. Security

Access to the new topics follows the platform-wide model (D4.8 §2.2.3): role-based policies restrict read/write per service or user identity. Two specific points to settle (Q8): whether semantic topics inherit the ACLs of their source topics (the safe default, since the semantic topic contains the same information in a richer form), and who may read the dead-letter topic, which by construction contains payloads that failed validation and may be malformed in unexpected ways.

---

## 10. Implementation plan

Each phase has an exit criterion. Phases 0–2 are the critical path to a usable core.

**P0 — Foundations.** Fix the namespaces (Q1). Create the artefacts repository and the routing registry format. Scaffold the Kafka Streams application with CI producing a versioned image, and deploy it to the dev cluster consuming a test topic as a no-op.
*Exit: the application runs on the dev cluster, consumes a configured topic, and reports its artefact versions.*

**P1 — Validation core on the manufacturing case.** Author the YARRRML mapping and the SHACL shapes for the FBK scheduler output against MSWS (S15). Embed CARML and Jena. Implement the conformant/non-conformant branch, the semantic topic and the dead-letter envelope with its Turtle report.
*Exit: a real scheduler message yields valid JSON-LD on the semantic topic with stable IRIs; a deliberately malformed message lands in the dead-letter topic with a report that names the violated constraint.*

**P2 — Benchmarking and hardening.** Profile mapping and validation throughput with representative volumes; set and verify the targets from Q6. Multi-instance operation, headers, retention, ACLs, the versioned release procedure and the replay runbook.
*Exit: sustained target rate with multiple instances; a rolling upgrade to a new ontology version demonstrated with no message loss.*

**P3 — Consumer enablement.** Bring at least one downstream consumer onto the semantic topic — the replenishment-alert routing case from D4.2 is the natural demonstrator, since it needs no hard-coded field parsing. Publish short integration notes for component owners.
*Exit: a consumer reacts to ontology-typed events end to end.*

**P4 *(optional, on demand)* — Knowledge graph.** Deploy the triplestore, configure the sink connector and the ruleset, and validate the inference and SPARQL use cases identified by the pilots (S5).
*Exit: inferred task dependencies and an operator work-sequence query answered over accumulated events.*

**P5 — Additional domains.** Repeat P1 for further producers (the logistics and healthcare schedulers are the obvious next candidates), reusing the manufacturing mapping as template.

---

## 11. Effort estimate

Derived from the analysis's estimate for the recommended architecture (15–21 person-weeks), adjusted for decisions taken since — principally that the knowledge-graph layer is now optional (S5) and that the Schema Registry work is conditional (Q12). Assumes 2–3 developers with Kafka Streams and semantic-web experience.

| Work package | Effort (pw) | Notes |
|---|---|---|
| Kafka Streams application (topology, routing registry, config, error handling, metrics) | 2–3 | |
| RML mappings incl. IRI templates + CARML integration + mapping tests | 2–3 | Manufacturing case; subsequent domains ~0.5–1 each |
| SHACL shapes + Jena integration + branching | 2–3 | |
| Dead-letter handling, report attachment, replay procedure | 1–2 | |
| Governance: repository, versioned release, CI/CD | 1 | |
| Benchmarking and tuning | 1–2 | SHACL and end-to-end only; no reasoner in the hot path |
| Integration testing (real cluster, failure scenarios, replay) | 2–3 | |
| **Core total** | **11–17** | |
| *Schema Registry integration (only if Avro is in use — Q12)* | *2–3* | Conditional |
| *Knowledge-graph layer (triplestore, sink connector, ruleset, queries)* | *1–2* | Optional, P4 |

For reference, the originally proposed design (heuristic mapper + inline OWL reasoning) was estimated at 22–33 pw and carried two HIGH-risk components. The adopted design removes both.

---

## 12. Open questions

### Tier 1 — blocks first code

| # | Question |
|---|---|
| **Q1** | **Namespace base URIs** — the vocabulary namespace and the instance/data namespace, under a controlled domain. Must be fixed before any RDF is produced; renaming later invalidates every IRI already minted. |
| **Q2** | **Topic scope for v1** — which source topics enter the routing registry first, and confirmation of the registry format proposed in §4.2. |
| **Q3** | **Semantic topic granularity** — one semantic topic per source topic (proposal: consumers subscribe by pattern; avoids every consumer reading every domain) versus a single shared `semantic-events` topic. |
| **Q4** | **SHACL shapes authorship and coverage** — shapes are a distinct artefact from the ontology and do not exist yet. Who authors them (proposal: TTS, co-reviewed), and which constraints are in scope for v1. |
| **Q5** | **Header conventions** — confirm the set proposed in §4.3, including the provenance headers. |

### Tier 2 — before pilot use

| # | Question |
|---|---|
| **Q6** | **Throughput and latency targets**, and the acceptance thresholds for the P2 benchmark. |
| **Q7** | **Retention** for the semantic and dead-letter topics (the dead-letter topic likely needs to outlive the semantic one, since it is acted on manually). |
| **Q8** | **ACLs**: do semantic topics inherit their source topic's access rules, and who may read the dead-letter topic. |
| **Q9** | **Replay ownership** — who monitors the dead-letter topic, who fixes the payload versus the mapping, and who re-publishes. |
| **Q10** | **Repository ownership and CI** — where the artefacts repository lives and who maintains its pipeline (§5.1 proposes a split). |
| **Q11** | **Deployment sizing** — namespace, instance count, resource requests/limits. |
| **Q12** | **Does any AI4Work producer actually use Avro / a schema registry today?** If all producers emit plain JSON, the Schema Registry work package disappears entirely (−2–3 pw). This is the single largest scope question in the estimate. |

### Tier 3 — later

| # | Question |
|---|---|
| **Q13** | **Trigger for deploying the knowledge-graph layer** — which concrete pilot use case justifies it (S5 leaves this to the pilots). |
| **Q14** | **Binary RDF serialization** (e.g. Jelly) if profiling shows JSON-LD serialization cost matters. Drop-in payload change, not an architectural one. |
| **Q15** | **Further domains** after manufacturing — logistics and healthcare scheduler outputs are the natural next mappings. |
| **Q16** | **`msws:ScheduleQuality`** — solver metadata (objective value, bound, solve time) is present in the scheduler output but has no ontology class; currently unmapped. Tracked for the final ontology deliverable. |
| **Q17** | **`drawer_box_mapping`** — static configuration modelled implicitly today; modelling drawer slots as named individuals would allow SHACL constraints over drawer assignments. |

---

## 13. Out of scope (v1)

Hot reload of semantic artefacts (S10); a notification topic for model changes (S12); modification of producers or consumers (S14); ontology maintenance itself (TTS, D4.1/D4.3); federated or multi-cluster semantic processing; and reasoning inside the streaming path in any form (S4).

---

## Annex A — Worked example (manufacturing)

Simplified fragment of the scheduler output, reduced to one operator, one order and one replenishment.

**Input (native JSON, as produced today):**

```json
{
  "schedule_date": "2026-07-09",
  "operators": ["op_1"],
  "boxes": [ { "type": "box_A", "size": { "width": 300, "height": 200, "depth": 150 } } ],
  "orders": [ { "order_id": 15, "box_type": "box_A", "due_date": "2026-07-09T14:00:00" } ],
  "operator_order_lists": { "op_1": [15] },
  "replenishments": [
    { "drawer": 3, "box": "box_A", "trigger_order_id": 15, "start_time": "2026-07-09T11:30:00" }
  ]
}
```

**Output (JSON-LD on the semantic topic).** Namespace bases are placeholders pending Q1; note the separation between the vocabulary namespaces (`msws:`, `sws:`) and the instance namespace (`d:`).

```json
{
  "@context": {
    "msws": "https://<vocab-base>/msws#",
    "sws":  "https://<vocab-base>/sws#",
    "d":    "https://<data-base>/",
    "xsd":  "http://www.w3.org/2001/XMLSchema#"
  },
  "@graph": [
    {
      "@id": "d:operator/op_1",
      "@type": ["msws:FillOperator", "sws:HumanActor"]
    },
    {
      "@id": "d:boxtype/box_A",
      "@type": "msws:PackagingBoxType",
      "msws:hasBoxShape": {
        "@id": "d:boxshape/box_A",
        "@type": "msws:BoxShape",
        "msws:hasWidth":  { "@value": "300", "@type": "xsd:integer" },
        "msws:hasHeight": { "@value": "200", "@type": "xsd:integer" },
        "msws:hasDepth":  { "@value": "150", "@type": "xsd:integer" }
      }
    },
    {
      "@id": "d:order/15",
      "@type": "msws:PackagingOrder",
      "msws:hasOrderID":      { "@value": "15", "@type": "xsd:integer" },
      "msws:hasDueDate":      { "@value": "2026-07-09T14:00:00", "@type": "xsd:dateTime" },
      "msws:hasPackagingBox": { "@id": "d:boxtype/box_A" }
    },
    {
      "@id": "d:fillingtask/2026-07-09/op_1/15",
      "@type": ["msws:FillingTask", "sws:Task"],
      "msws:fillsOrder":   { "@id": "d:order/15" },
      "sws:assignedTo":    { "@id": "d:operator/op_1" },
      "msws:waitsForTask": { "@id": "d:replenishtask/2026-07-09/drawer-3/15" }
    },
    {
      "@id": "d:replenishtask/2026-07-09/drawer-3/15",
      "@type": ["msws:ReplenishTask", "sws:Task"],
      "msws:hasDrawerID":   { "@value": "3", "@type": "xsd:integer" },
      "msws:replenishWith": { "@id": "d:boxtype/box_A" },
      "msws:hasStartTime":  { "@value": "2026-07-09T11:30:00", "@type": "xsd:dateTime" }
    }
  ]
}
```

What the transformation achieves: an array entry becomes a typed individual (`op_1` → a *FillOperator*, hence also a *HumanActor*, so class-hierarchy routing works without the consumer knowing the manufacturing vocabulary); strings become typed literals the validator can check; and a bare foreign key (`trigger_order_id: 15`) becomes an explicit `waitsForTask` relationship that a reasoner and SPARQL can traverse. Every `@id` is derived from message content, so reprocessing is idempotent (§8.3).

**Property names above follow the D4.2 chapter and must be verified against the current `msws.ttl` / `sws.ttl`** before the mapping is authored — in particular the task-to-operator assignment property, which D4.2 describes as inherited from `sws:Task` without naming it.

---

## Annex B — Risk register

Risks identified by the technical analysis of the original proposal, and their status under the adopted design.

| Risk | Severity (analysis) | Status |
|---|---|---|
| OWL reasoning latency in the streaming path | HIGH | **Retired** by S4 — reasoning moved off-path into the triplestore, which is itself optional |
| Heuristic field mapping causing silent semantic corruption | HIGH | **Retired** by S3 — declarative RML mappings are explicit and total |
| Undefined IRI minting strategy (duplicate/conflicting individuals) | HIGH | **Retired** by S7 — deterministic subject-map templates; also delivers replay idempotence |
| No zero-downtime ontology update strategy | MEDIUM | **Addressed** by S10/S11 — versioned redeployment, rolling upgrade, version in headers |
| Single point of failure for the semantic layer | MEDIUM | **Mitigated** — multiple instances; source topics untouched (S14) so consumers can fall back; triplestore failure isolated |
| SHACL validation throughput uncharacterised | MEDIUM | **Live** — mandatory early benchmarking (P2, Q6); mitigations listed in §8.1 |
| Consumers running stale mappings after model change | LOW–MEDIUM | **Addressed** by S10/S12 — version alignment agreed before release; version in headers |
| `msws:ScheduleQuality` deferred; solver metadata unmapped | LOW | **Open** — Q16 |
| `drawer_box_mapping` not modelled as individuals | LOW | **Open** — Q17 |
