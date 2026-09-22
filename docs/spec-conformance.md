# Specification conformance — SEM-01 v1.0

Requirement-by-requirement status of this implementation against
[SEM-01](SEM-01_Kafka_Semantic_Enhancement_spec.md), with the evidence for
each claim: the code that implements it and the test that proves it. The
end-to-end scenarios (E2E-*) are defined in
[testing/E2E-TEST-PLAN.md](testing/E2E-TEST-PLAN.md).

**Review date:** 2026-09-23. **Legend:** ✅ conformant · ⚠️ conformant with a
documented deviation · 🟡 partial · ❌ not implemented · ⏸ optional / deferred
by the spec itself.

---

## 1. Review findings (fixed in this revision)

A line-by-line review of the code against the spec found eleven defects.
Each is fixed, and each has a regression test that was verified to **fail
when the defect is reintroduced** (for R1 and R4, by temporarily reverting
the fix and re-running the test).

| # | Spec | Defect found | Fix | Regression test |
|---|---|---|---|---|
| R1 | §4.1, S10 | One set of mapping/validation/serialization engines was shared by **every stream thread** of a route, although the engines are not thread-safe and the javadoc promised one per thread | Each processor (one per stream task) loads its own `RouteArtefacts` | `SemanticTopologyBuilderTest.everyProcessorInstanceOwnsItsOwnEngines`; E2E runs 2 threads × 3 partitions |
| R2 | §5.2, S10 | Artefacts were loaded lazily at task initialisation: a broken shape file crashed each stream thread on assignment, the handler replaced it, forever — while `/healthz` reported healthy | `SemanticTopologyBuilder.build` loads every route's artefacts eagerly; the process refuses to start | `aBrokenArtefactFailsTheBuildInsteadOfTheStreamThread`; E2E-F2 |
| R3 | §4.3, S9 | The dead-letter "original payload" was re-parsed and pretty-printed, not verbatim — duplicate JSON keys were silently dropped, numbers reformatted, so a replay was not byte-exact | `originalPayload` is the exact source text (or `originalPayloadBase64`); envelope schema bumped to `dead-letter/v2` | `DeadLetterEnvelopeTest`; E2E-02, E2E-03, E2E-06 |
| R4 | §4.3 | **Untyped, dangling nodes passed validation and were published.** A replenishment whose `trigger_order_id` names an order absent from the schedule yields an untyped `d:fillingtask/99` that no `sh:targetClass` shape sees | Route-independent `OutputContract` (every node typed) + domain shape `shp:WaitingTaskShape` (`sh:targetSubjectsOf msws:waitsForTask`) | `ManufacturingCaseTest.aReplenishmentForAnOrderNotInTheScheduleIsNonConformant`; E2E-04 |
| R5 | S8 | Separation of instance and vocabulary namespaces was a convention only — nothing enforced it | Namespaces pinned in `manifest.yaml`; `OutputContract` checks every subject, predicate and class on every record | `OutputContractTest`, `ArtefactManifestTest` |
| R6 | S13, Annex A | Ontologies were never loaded; the Annex A instruction "property names must be verified against msws.ttl" was manual | `ArtefactConsistency` at startup: `owl:versionInfo` must equal `manifest.ontologyVersion`, and every vocabulary term used by a mapping or shape must be declared in the ontologies | `ArtefactConsistencyTest` (version mismatch, renamed property, misspelt target class); E2E-F2 |
| R7 | §4.1, §4.3 | A JSON-LD serialization failure was reported as stage `validation` (§4.1 puts "transform into a JSON-LD document" in stage 2); when validation itself threw, the mapped JSON-LD was missing from the dead-letter record although mapping had succeeded | Serialization is part of the Map stage; the mapped document always travels with a validation-stage failure | `SemanticTopologyBuilderTest.nonConformantMessage…`, `unparseableMessage…` |
| R8 | §8.4 | No *mapped* or *validated* counters (the spec lists consumed, mapped, validated, published, dead-lettered) | `sembus_records_mapped_total`, `sembus_records_validated_total`; plus a serialization timer (see F5) | `metricsCountEveryStageOfSection84`; E2E-09 |
| R9 | S14, §4.2 | The registry accepted `semanticTopic == deadLetterTopic`, and a route consuming another route's output topic (the layer feeding itself) | Both rejected at load time | `RoutingRegistryTest` (2 new cases) |
| R10 | S11 | Producer-supplied `ai4work.*` headers (e.g. from a dead-letter record re-published with its headers) were carried through next to the pipeline's own, giving consumers two contradictory ontology versions | Inherited headers in the reserved `ai4work.*` namespace are dropped; all others pass through (S14) | `producerHeadersPassThroughButReservedAi4workHeadersAreNotInherited`; E2E-08 |
| R11 | §8.3 | The canonical ordering sorted *every* JSON array, including `@list` members — which would reorder an RDF list | `@list` arrays keep their order | `JsonLdSerializerTest.rdfListOrderIsPreservedWhileEverythingElseIsSorted` |

Also added during the review (not spec defects, but gaps in operability):

- **Startup topic verification** (`TopicVerifier`): the layer never creates
  topics (§7), and a missing topic used to produce an endless
  thread-replacement loop. It now refuses to start, naming the missing topics
  (E2E-F1). Disable with `SEMBUS_VERIFY_TOPICS=false`.
- **Golden expected output** for the Annex A input
  (`artefacts/tests/manufacturing/valid-schedule.expected.ttl`), reviewed
  node by node against Annex A, compared by graph isomorphism in a unit test
  and in E2E-01.
- **Round-trip test**: the published JSON-LD, read back, is isomorphic to the
  graph that was validated — §4.1 validates "the JSON-LD document"; the
  pipeline validates the graph and then serializes it, which is only
  equivalent if serialization is lossless.
- **Benchmark generator fix**: multi-order synthetic events contained a box
  type with two widths, so the 10-order row of the P2 benchmark had timed
  non-conformant graphs. Fixed, guarded by `BenchmarkPayloadGeneratorTest`,
  and the report corrected ([benchmarks/](benchmarks/)).

---

## 2. Decisions log (§3)

| # | Decision | Status | Evidence |
|---|---|---|---|
| S1 | Alignment enforced at runtime, at the bus | ✅ | `SemanticProcessor`; E2E-01, E2E-02 |
| S2 | Kafka Streams semantic pipeline | ✅ | `SemanticTopologyBuilder`, Kafka Streams 4.3.0 |
| S3 | Declarative RML (YARRRML) on an embeddable engine | ✅ | CARML 0.4.13; YARRRML compiled by `tools/compile-mappings.sh` (CI checks staleness); no payload knowledge in Java; mis-mapping detected at deploy by `ArtefactConsistency` (R6) |
| S4 | No OWL reasoning on the streaming path | ✅ | No reasoner invoked anywhere; ontologies are read only for the deploy-time consistency check |
| S5 | Knowledge graph optional and detachable | ⏸ | Not deployed (P4); the core has no dependency on it |
| S6 | JSON-LD on semantic topics | ✅ | `JsonLdSerializer`; round-trip test; E2E-01 |
| S7 | Deterministic, replay-stable IRIs; no blank nodes | ⚠️ | Determinism: E2E-05 (duplicate and re-ordered input → byte-identical output). No blank nodes: `OutputInvariants`, `sh:nodeKind sh:IRI`, E2E-01. **Deviation:** task IRI templates omit date/operator — [findings F7](findings.md) |
| S8 | Global IRIs; vocabulary and instance namespaces separate | ✅ | `manifest.yaml` `namespaces`; `OutputContract` (R5); base URIs are placeholders pending Q1 |
| S9 | Dead-letter topic with full SHACL report (Turtle) | ✅ | `DeadLetterEnvelope` v2 (R3); E2E-02 |
| S10 | Versioned redeployment, pinned artefact versions, no hot reload | ✅ | `manifest.yaml`; version pin checked (R6); no reload code path; rolling upgrade E2E-12 |
| S11 | Ontology version in message headers | ✅ | `ai4work.ontology.version` (+ mapping, shapes, pipeline); mixed-version window observed in E2E-12; provenance cannot be spoofed (R10) |
| S12 | No `ontology.changes` topic | ✅ | Deliberately absent |
| S13 | Ontologies, mappings, shapes versioned together; loaded at deployment | ✅ | `artefacts/`; `ArtefactConsistency` (R6) |
| S14 | No modification to producers or consumers; opt-in per topic | ✅ | `RoutingRegistry` (R9); E2E-07 (source bytes unchanged, nothing written to the source topic, unrouted topic never consumed) |
| S15 | Manufacturing case first | ✅ | `manufacturing-schedule` route |

## 3. Architecture (§4)

| Clause | Status | Evidence / note |
|---|---|---|
| §4.1 stage 1 — ingest JSON | ✅ | |
| §4.1 stage 1 — ingest Avro | ❌ | Conditional on Q12 (does any producer use Avro?) |
| §4.1 stage 2 — map to JSON-LD | ✅ | RML + no-blank-node invariant + serialization (R7) |
| §4.1 stage 3 — validate (shapes) | ✅ | Jena SHACL + `OutputContract` (R4, R5) |
| §4.1 stage 4 — publish / quarantine | ✅ | E2E-01…04 |
| §4.1 stage 5 — materialise (optional) | ⏸ | P4 |
| §4.1 stateless, deterministic per record | ✅ | No state stores; E2E-05 |
| §4.2 opt-in routing registry, proposed format | ✅ | Accepts the YARRRML reference literally; strict validation (R9) |
| §4.3 semantic record: key unchanged | ✅ | E2E-01, E2E-11 (key, partition and per-key order preserved) |
| §4.3 semantic record: JSON-LD, `@context`, typed nodes with `@id` | ✅ | R4; E2E-01 checks every node |
| §4.3 headers (proposed set) | ✅ | Plus `ai4work.shapes.version` and `ai4work.route.id` — **to be confirmed under Q5** |
| §4.3 dead-letter: original verbatim, mapped JSON-LD, stage, Turtle report, reason header | ✅ | R3, R7; E2E-02, E2E-03 |
| §4.4 two namespaces | ✅ | Placeholder base URIs — Q1 still open |
| §4.4 deterministic templates | ⚠️ | Deterministic ✅; template shape deviates from the §4.4 example — F7 |
| §4.4 no blank nodes, including nested structures | ✅ | Box shapes get their own IRI |
| §4.4 global scope | ✅ | Same entity → same IRI across events (E2E-05, E2E-11) |
| §4.5 knowledge graph | ⏸ | P4 |

## 4. Governance, stack, deployment, operations (§5–§9)

| Clause | Status | Evidence / note |
|---|---|---|
| §5.1 one repository: ontologies, mappings, shapes, routing, tests | ✅ | `artefacts/` |
| §5.2 pinned release, rolling upgrade, no hot reload | ✅ | E2E-12 |
| §5.3 change communication outside the bus | ✅ | Process, not code |
| §6 Kafka Streams, CARML, YARRRML, JSON-LD, Jena SHACL, DLQ | ✅ | |
| §6 CI producing a versioned image; Helm chart | ✅ | `.github/workflows/`, `deploy/helm/` |
| §6 GraphDB / Fuseki | ⏸ | P4 |
| §6 schema registry | ❌ | Only if Q12 says Avro is in use |
| §7 env/ConfigMap config; artefacts baked or mounted | ✅ | |
| §7 instances ≤ partitions of busiest topic | 🟡 | Documented in the Helm chart and PRODUCTION.md; not enforced |
| §7 structured JSON logs | ✅ | logstash encoder |
| §7 topics created with explicit retention | ✅ | E2E provisioning (semantic 7 d, dead-letter 30 d); pipeline verifies existence at startup and never creates topics. Production values are Q7 |
| §7 topic ACLs | ❌ | Q8 open; client authentication supported via `SEMBUS_KAFKA_*` / Secret |
| §8.1 benchmark with real shapes | ✅ | [benchmarks/](benchmarks/) — baseline only; **targets (Q6) do not exist** |
| §8.2 multiple instances; source topics as buffer | ✅ | E2E-12 (two instances, one stopped mid-stream, no loss) |
| §8.3 at-least-once sufficient; duplicates converge | ✅ | E2E-05, E2E-12 (duplicates counted and shown to be harmless) |
| §8.3 dead-letter replay | ✅ | E2E-06; [runbook](runbooks/dead-letter-replay.md). Ownership is Q9 |
| §8.4 per-route counters, latency percentiles, versions in use | ✅ | R8; E2E-09 |
| §9 role-based access to the new topics | ❌ | Platform concern (Q8) |

## 5. Implementation plan (§10)

| Phase | Exit criterion | Status |
|---|---|---|
| P0 | Runs, consumes a configured topic, reports artefact versions | ✅ E2E-00 |
| P1 | Real message → valid JSON-LD with stable IRIs; malformed → DLQ with a report naming the violated constraint | ✅ E2E-01, E2E-02 |
| P2 | Sustained target rate with multiple instances; rolling upgrade to a new ontology version with no message loss | 🟡 Rolling upgrade with no loss **demonstrated** (E2E-12). "Sustained *target* rate" cannot be claimed: no target exists (Q6). Retention/ACL policy, versioned release procedure beyond the demo, and replay ownership remain open |
| P3 | A consumer reacts to ontology-typed events end to end | 🟡 Demonstrated with a reference consumer that selects nodes by class, with no knowledge of the producer's JSON (E2E-10). No real AI4Work component has been onboarded yet |
| P4 | Inferred dependencies and SPARQL over accumulated events | ⏸ Optional, not started |
| P5 | Further domains | ❌ Not started |

## 6. Annex A

⚠️ The Annex A input produces the Annex A graph except for three documented
deviations, all stated in the golden file itself
(`artefacts/tests/manufacturing/valid-schedule.expected.ttl`):
task IRI templates (F7), missing `sws:assignedTo` (F1), additional schedule
node (F2).

## 7. Still open — needs an owner decision, not more code

Q1 base URIs · Q5 header set (two extras) · Q6 throughput targets · Q7
retention values · Q8 ACLs · Q9 replay ownership · Q12 Avro · F1
`operator_order_lists` · F3 real ontologies from TTS · F6 concurrency
scaling (needs profiling on dedicated hardware) · F7 task identity.
