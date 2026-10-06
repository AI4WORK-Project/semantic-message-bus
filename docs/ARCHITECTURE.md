<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Architecture — what is built

A working description of the system as it exists in this repository today,
for anyone who needs to understand it before contributing, consuming from
it, or producing into it. For *why* it's built this way, see the
[spec](SEM-01_Kafka_Semantic_Enhancement_spec.md) (§2–§4) and
[ADR 0001](adr/0001-rml-shacl-jsonld.md). For operating it, see
[GUIDE.md](GUIDE.md) and [PRODUCTION.md](PRODUCTION.md).

## In one sentence

A Kafka Streams application sits beside existing AI4Work topics, without
touching them, and for every route configured in `artefacts/routing.yaml` it
maps each message to an ontology-typed JSON-LD document (RML/CARML),
validates it against SHACL shapes (Jena), and publishes the result to a new
semantic topic — or, if it doesn't conform, to a dead-letter topic with a
full explanation.

## Data flow

```
                          ┌─────────────────────────────────────────┐
                          │        Kafka Streams application         │
                          │                                           │
  mfg.schedule.output ───▶│  ingest → map (RML) → validate (SHACL)   │
  (untouched, existing)   │              │                │           │
                          │         conforms?          fails?         │
                          │              │                │           │
                          │              ▼                ▼           │
                          └──────────────┼────────────────┼───────────┘
                                         ▼                ▼
                       mfg.schedule.output.semantic   semantic.dead-letter
                       (JSON-LD, ontology-typed)      (envelope + SHACL report)
```

One instance of this flow exists per **route** — `manufacturing-schedule` is
the only one registered today (`artefacts/routing.yaml`). It maps FBK's
manufacturing-scheduler solution output (`mappings/msws/fbk-solution.yarrrml.yml`,
`shapes/msws/fbk-solution.shapes.ttl`), not the SEM-01 Annex A example, which
the scheduler does not emit ([findings.md](findings.md) F8;
[testing/fbk-contract.md](testing/fbk-contract.md)). Adding a route
never changes this diagram; it adds another instance of it, reading a
different source topic and writing to its own semantic/dead-letter topics.
See [GUIDE.md §3.3](GUIDE.md#33-adding-a-whole-new-source-topic--domain).

## Components

### Semantic artefacts (`artefacts/`) — the data, not the code

| Path | What | Owned by (spec Q10) |
|---|---|---|
| `ontologies/*.ttl` | RDF classes/properties (OWL) | TTS — **currently a placeholder subset**, see [findings.md](findings.md) F3 |
| `mappings/<domain>/*.yarrrml.yml` + compiled `*.rml.ttl` | Field-by-field payload → ontology mapping | Co-authored (TTS + producer-side knowledge) |
| `shapes/<domain>/*.shapes.ttl` | SHACL constraints checked at runtime | TTS-led, co-reviewed |
| `routing.yaml` | Which topics are processed, with which artefacts | UNP |
| `manifest.yaml` | Pinned versions of the above for this release | UNP, bumped on every artefact change |
| `context/*.jsonld` | JSON-LD `@context` used to compact pipeline output | UNP |

This split is deliberate (S13): everything here is versioned together in one
place, and none of it is Java code — see
[docs/semantic-validations.md](semantic-validations.md) for how to change
the shapes and [GUIDE.md §3.2](GUIDE.md#32-mapping-a-new-source-field) for
the mappings.

### Pipeline (`pipeline/src/main/java/eu/ai4work/semantic/`)

| Package | Responsibility |
|---|---|
| `app` | `Main` — boot sequence: load and cross-check artefacts, build the topology (loading every route's artefacts eagerly), verify topics exist (`TopicVerifier`), start Kafka Streams, serve the admin endpoints |
| `config` | `PipelineConfig` (env-driven runtime config), `ArtefactManifest` (versions + S8 namespaces), `ArtefactConsistency` (deploy-time check: ontology version pin, every mapping/shape term declared in the ontologies), `KafkaClientProperties` (the mTLS/SASL escape hatch) |
| `routing` | `RoutingRegistry`/`Route` — parses and validates `routing.yaml`; this is what makes S14 ("untouched topics") enforceable rather than just a promise |
| `mapping` | `RmlMappingEngine` (wraps CARML), `RmlSourceRewriter` (adapts engine-neutral RML to CARML's stream-source form), `OutputInvariants` (defensive no-blank-node check, S7) |
| `validation` | `ShapeValidator` (Jena SHACL + the output contract, one merged report), `OutputContract` (§4.3 typed nodes, S8 namespaces — checks no domain shape can express), `ValidationOutcome` |
| `serialization` | `JsonLdSerializer` — RDF → compacted, canonically-ordered JSON-LD (Titanium) |
| `topology` | `SemanticTopologyBuilder` (wires one branch per route), `SemanticProcessor` (the per-record map→validate→publish/quarantine logic), `RouteArtefacts` (the engines for one route — one set per stream task, never shared between threads) |
| `model` | `SemanticHeaders`, `FailureStage`, `DeadLetterEnvelope` — the wire contracts |
| `observability` | `PipelineMetrics` (Prometheus), `AdminServer` (`/healthz`, `/readyz`, `/metrics`, `/artefacts`) |

**Nothing in this tree is payload-specific.** No class knows what a
"packaging order" or a "drawer" is — that knowledge lives entirely in
`artefacts/`. If you ever find yourself writing an `if` on a field name
here, stop (see [GUIDE.md §3.4](GUIDE.md#34-when-you-do-need-to-touch-java)).

### Message contracts

**Semantic topic**: key unchanged from the source record; value is JSON-LD
(`@context` + `@graph` of typed, `@id`-bearing nodes, canonically ordered so
reprocessing is byte-identical); headers carry route id, artefact versions,
and provenance back to the source record (`SemanticHeaders`, spec §4.3).

**Dead-letter topic**: same key and provenance headers, plus
`ai4work.failure.stage`/`ai4work.failure.reason`; value is a JSON envelope
with the original payload, the mapped JSON-LD if mapping succeeded, and the
full SHACL validation report in Turtle (`DeadLetterEnvelope`, S9).

Full detail, with real examples: [GUIDE.md §2](GUIDE.md#2-using-it).

### Deployment

- [`Dockerfile`](../Dockerfile) — multi-stage build, artefacts baked in, runs
  as non-root.
- [`docker-compose.yml`](../docker-compose.yml) — local single-broker dev
  stack.
- [`deploy/helm/semantic-bus/`](../deploy/helm/semantic-bus) — Kubernetes
  chart; `values-production.yaml` layers on hardening (security context,
  PDB, NetworkPolicy, ServiceMonitor).
- [`.github/workflows/`](../.github/workflows) — CI (test/build/lint on
  every push, plus the pinned FBK contract check, job `fbk-contract`) and
  release (image publish on version tags).

## What's implemented vs. the spec's phases

The spec ([§10](SEM-01_Kafka_Semantic_Enhancement_spec.md#10-implementation-plan))
lays out six phases. Where this repository actually is:

| Phase | Status |
|---|---|
| P0 — foundations | ✅ Done |
| P1 — validation core (manufacturing case) | ✅ Done, verified against a real Kafka broker |
| P2 — benchmarking & hardening | 🟡 Benchmark baseline ([benchmarks/](benchmarks/)); **multi-instance rolling upgrade to a new ontology version with no message loss demonstrated** (E2E-12). No throughput target exists to verify against (Q6) |
| P3 — consumer enablement | 🟡 Exit criterion demonstrated with a reference consumer that reacts by ontology class (E2E-10); no real AI4Work component onboarded yet |
| P4 — knowledge graph (optional) | ❌ Not started, by design (S5) — deployed only if a pilot needs it |
| P5 — additional domains | ❌ Not started — `manufacturing-schedule` is the only route |

The requirement-by-requirement status, with the test behind each claim, is
[spec-conformance.md](spec-conformance.md); the end-to-end suite is
[testing/E2E-TEST-PLAN.md](testing/E2E-TEST-PLAN.md).

See [findings.md](findings.md) for known gaps within what *is* built
(scheduler fields RML cannot map because they are positional, schedule-local
operator IRIs, task IRIs without a schedule identifier, the placeholder
ontology, etc.), and [open-questions-plan.md](open-questions-plan.md) for
who has to decide each open question.

## Design decisions worth knowing before you change anything

The full log is spec §3 (S1–S15); the ones that shape the code most directly:

- **S3 — declarative mapping.** No mapping logic in Java, ever. See
  [semantic-validations.md](semantic-validations.md) and
  [GUIDE.md §3](GUIDE.md#3-extending-it).
- **S4 — no reasoning on the hot path.** SHACL checks structure
  (cardinality/datatype/class-membership); inference, if it ever exists,
  happens in the optional triplestore (P4), never in this application.
- **S7/S8 — deterministic IRIs, no blank nodes, two namespaces.** This is
  the property that makes replay and duplicate delivery safe (§8.3) —
  enforced by the mapping's subject-map templates and defensively by
  `OutputInvariants`.
- **S10 — versioned redeployment, never hot reload.** Every artefact change
  is a new `manifest.yaml` version and a redeploy. There is no code path
  that re-reads an artefact while the process runs.
- **S14 — non-invasiveness.** A topic not in `routing.yaml` is never
  subscribed to. This is enforced by `RoutingRegistry`, not just documented.
