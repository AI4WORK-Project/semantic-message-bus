<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# End-to-end test plan

How to prove, against a real Kafka broker, that the semantic bus does what
[SEM-01](../SEM-01_Kafka_Semantic_Enhancement_spec.md) says it does. Every
scenario below is automated; one command runs them all and writes a
self-contained report. [spec-conformance.md](../spec-conformance.md) maps
each spec requirement to the scenario (or unit test) that covers it.

---

## 1. Scope

**In scope:** the full data path — producer → source topic → pipeline
(map, validate, publish/quarantine) → semantic / dead-letter topics →
downstream consumer — plus startup behaviour, the admin endpoints, and a
multi-instance rolling upgrade under load.

**Not in scope:** the optional knowledge-graph layer (P4, not built);
throughput *targets* (none exist — Q6; see [benchmarks](../benchmarks/)
for measured baselines); security (the E2E broker is PLAINTEXT — client
authentication is covered by unit tests of `KafkaClientProperties`);
Kubernetes (the Helm chart is linted/rendered in CI, not deployed here).

## 2. What you need

- Docker with Compose v2 (Docker Desktop is fine). Nothing else: the build,
  the broker, the pipeline and the test runner all run in containers.
- ~4 GB free memory for Docker; host ports **18080** and **18081** free.
- `curl` and `python3` on the host (used by the orchestration script; both
  ship with macOS and most Linux distributions).
- Network access on the first run (Maven dependencies, images); later runs
  reuse the `sembus-m2` volume.

The fixtures are only meaningful if they match what the scheduler really
emits. That is checked separately, not by this suite:
[`tools/check-fbk-contract.sh`](../../tools/check-fbk-contract.sh) validates
every fixture against FBK's JSON Schema and runs FBK's own example output
through the mapping and shapes (CI job `fbk-contract`;
[fbk-contract.md](fbk-contract.md)). Run it before this suite after any
fixture, mapping or shapes change.

## 3. Running it

```bash
./e2e/run-e2e.sh                 # everything; tears the stack down afterwards
./e2e/run-e2e.sh --keep          # leave the stack running to explore
./e2e/run-e2e.sh --skip-upgrade  # functional scenarios only (~3 min)
./e2e/run-e2e.sh --skip-secure   # no secured-broker phase
./e2e/run-e2e.sh --load=6000 --rate=200   # heavier rolling-upgrade load
```

Exit code 0 means every scenario passed. A full run takes roughly 6–10
minutes on a laptop, most of it building the image and the load phase.

## 4. Test environment

```
                 docker network sembus-e2e_default
 ┌───────────────┐      ┌──────────────────────┐      ┌───────────────────────┐
 │ runner        │─────▶│ kafka (KRaft, 4.3.2) │◀────▶│ pipeline   (v1, :18080)│
 │ maven+JDK 21  │      │ auto-create OFF      │      │ pipeline-v2 (v2,:18081)│
 │ JUnit -Pe2e   │      └──────────────────────┘      │ same image, new        │
 │ E2eLoad       │─────────── HTTP /readyz /metrics ─▶│ ontology version       │
 └───────────────┘                                    └───────────────────────┘
```

| Component | Definition |
|---|---|
| Stack | [`e2e/docker-compose.e2e.yml`](../../e2e/docker-compose.e2e.yml) |
| Orchestration | [`e2e/run-e2e.sh`](../../e2e/run-e2e.sh) |
| Functional scenarios | [`EndToEndIT`](../../pipeline/src/test/java/eu/ai4work/semantic/e2e/EndToEndIT.java) (JUnit, tag `e2e`, excluded from `mvn test`) |
| Load / upgrade driver | [`E2eLoad`](../../pipeline/src/test/java/eu/ai4work/semantic/e2e/E2eLoad.java) |
| Reference consumer (P3) | [`ReplenishmentAlertConsumer`](../../pipeline/src/test/java/eu/ai4work/semantic/e2e/ReplenishmentAlertConsumer.java) |
| Fixtures | `artefacts/tests/manufacturing/*.json` — in the shape of FBK's real solution contract, schema-valid ([fbk-contract.md](fbk-contract.md)) |
| Expected output | `artefacts/tests/manufacturing/valid-schedule.expected.ttl` (reviewed golden graph) |

**Topics** are provisioned by the `topics` service, never by the pipeline
or the broker (spec §7):

| Topic | Partitions | Retention | Role |
|---|---|---|---|
| `mfg.schedule.output` | 3 | 7 d | source (the route's input) |
| `mfg.schedule.output.semantic` | 3 | 7 d | semantic output — same partition count as the source, so partitioning and per-key order are preserved |
| `semantic.dead-letter` | 3 | 30 d | quarantine — outlives the semantic topic (Q7: it is acted on by hand) |
| `mfg.unrouted.topic` | 1 | default | control: not in the routing registry, must never be consumed |
| `mfg.replenishment.alerts` | 1 | default | output of the P3 reference consumer |

**Pipeline configuration under test:** 2 stream threads over 3 partitions
(so one instance runs several stream tasks — the setting that exposed
finding R1); `commit.interval.ms=1000` set through the `SEMBUS_KAFKA_*`
escape hatch; `auto.offset.reset=earliest`.

**Derived artefact sets** (generated into `e2e/.work/`, never committed):
`artefacts-v2` bumps the ontology version (`owl:versionInfo` and
`manifest.yaml` together) for the upgrade; `artefacts-broken` bumps only
the manifest, to prove an inconsistent set is refused.

## 5. Entry and exit criteria

**Entry:** unit suite green (`mvn test`); image builds; broker healthy.
**Exit:** every scenario PASS in `summary.md`; no scenario skipped unless
requested with a flag.

## 6. Scenario catalogue

Outputs are always correlated to the exact input record through the
pipeline's provenance headers (`ai4work.source.topic/.partition/.offset`,
§4.3) — no scenario depends on what else the topics contain.

### Startup (run before topics exist)

| ID | Spec | Steps | Expected |
|---|---|---|---|
| **E2E-F1** | §7 | Start the pipeline with no topics provisioned | Process exits non-zero; log names the missing topics. (Previously: endless stream-thread replacement while `/healthz` reported 200.) |
| **E2E-F2** | S10, S13 | Start with an artefact set whose manifest pins an ontology version the ontologies do not declare | Process exits non-zero with "refusing to deploy", listing the mismatch |

### Functional (JUnit, `EndToEndIT`)

| ID | Spec | Steps | Expected |
|---|---|---|---|
| **E2E-00** | P0 exit | Query every instance's admin endpoints | `/healthz`, `/readyz` 200; `/artefacts` state RUNNING and versions equal `manifest.yaml`; `/metrics` exports `sembus_build_info` with the ontology version |
| **E2E-01** | P1 exit, §4.3, S6, S7, S11 | Produce `valid-schedule.json` (a 4-order, 2-operator solution in FBK's contract shape) with a key | Semantic record: same key and partition; JSON-LD with `@context`; every node has `@id` and `@type`, none blank; **graph isomorphic to the golden `valid-schedule.expected.ttl`**; route/ontology/mapping/shapes/pipeline version headers correct |
| **E2E-02** | P1 exit, S9, §4.3 | Produce `invalid-schedule.json` — valid against FBK's JSON Schema, but: replenishment of drawer 1 with box F while drawer 1 holds box A; box F mapped to disabled drawer 4 (leaving enabled drawer 3 empty, a fourth violation since shapes 0.4.0, not asserted here); order 16 in both operators' lists | Nothing on the semantic topic. Dead-letter envelope v2: stage `validation`, original payload **byte-identical**, mapped JSON-LD attached, parseable Turtle report with `sh:conforms false` and all three violations ("only be replenished with the box type the schedule assigns", "disabled drawer must not be assigned a box type", "assigned to exactly one operator"); failure headers present, reason mentions `drawer` |
| **E2E-03** | §4.3 | Produce truncated JSON | Dead-letter, stage `mapping`, verbatim payload, no mapped JSON-LD, no report |
| **E2E-04** | §4.3 (R4) | Produce `dangling-replenishment.json` (replenishment for `order_id` 99, which is in no operator's list) | Quarantined with a report naming `TypedNodeConstraintComponent` and `d:fillingtask/99`; nothing published |
| **E2E-05** | §8.3, S7 | Produce the same event twice, then the same event with every field and array reordered | All three semantic records are **byte-identical** |
| **E2E-06** | S9, §8.3 | Produce `invalid-schedule.json`; from the dead-letter envelope alone, recover the exact bytes, fix the three errors (box F mapped to enabled drawer 3 instead of 4; replenishment moved to drawer 3; order 16 removed from operator 1's list), re-publish to the **source** topic | Recovered bytes equal the original; the corrected event is published (`d:order/16`, `d:replenishtask/17/drawer-3`) |
| **E2E-07** | S14 | (a) Produce one event; compare source-topic end offsets and re-read the record. (b) Produce to `mfg.unrouted.topic` | (a) Source topic grew by exactly one record, which is byte-identical to what was produced. (b) No output of any kind; the pipeline's consumer group has committed offsets for the source topic and **none** for the unrouted, semantic or dead-letter topics |
| **E2E-08** | S11, S14 (R10) | Produce with a `traceparent` header and spoofed `ai4work.ontology.version` / `ai4work.source.offset` headers | `traceparent` passes through; exactly one of each `ai4work.*` header, carrying the pipeline's values |
| **E2E-09** | §8.4 (R8) | Snapshot metrics; produce one valid, one invalid, one unparseable event | Deltas across all instances: consumed +3, mapped +2, validated +2, published +1, dead-lettered{validation} +1, {mapping} +1 |
| **E2E-10** | P3 exit | Start the reference consumer; produce `valid-schedule.json` | An alert appears on `mfg.replenishment.alerts` for `d:replenishtask/17/drawer-3`: drawer 3, replenish with `d:boxtype/F`, blocked task `d:fillingtask/17`, operator `d:operator/0` (the operator the blocked task is `sws:assignedTo`), source ontology version from the header — derived purely from the `msws:ReplenishTask` class and ontology properties (`msws:waitsForTask`, `sws:assignedTo`); the consumer contains no scheduler field names |
| **E2E-11** | §4.3 | Produce 3 events for each of 6 keys | Every output keeps its key and partition; per key, outputs appear in production order |

### Multi-instance rolling upgrade (`E2eLoad`)

| ID | Spec | Steps | Expected |
|---|---|---|---|
| **E2E-12a** | S10 | Start `pipeline-v2` (ontology `9.0.0-e2e-upgrade`) while v1 runs under load | v2 becomes ready and joins the consumer group; reports the new version |
| **E2E-12b** | §8.2 | Stop v1 gracefully mid-stream | Clean shutdown |
| **E2E-12** | **P2 exit**, S10, S11, §8.2, §8.3 | 3,000 distinct conformant events at ~100/s: the first 90% while v2 joins and v1 stops, the last 10% only after v1 has stopped; wait for lag 0; verify | **Every event delivered at least once (no loss)**; records carry both ontology versions (mixed window observable, S11); the last 10% of the stream carries only the new version; no dead letters; duplicates counted and reported (allowed: at-least-once, and they are byte-identical by E2E-05) |

### Secured broker (SASL/SCRAM + ACLs, after the upgrade phase)

The broker's `SECURE` listener (`kafka:9094`, SASL_PLAINTEXT, SCRAM-SHA-512)
enforces ACLs through `StandardAuthorizer`; PLAINTEXT clients stay super
users, so the scenarios above are unaffected. Users, ACLs and test
credentials: `e2e/secure/README.md`. The plaintext instances are stopped
first so the probe is enriched only once.

| ID | Spec | Steps | Expected |
|---|---|---|---|
| **E2E-S1** | §9, Q8 | Start `pipeline-secure` with `SEMBUS_KAFKA_PROPERTIES_FILE` and only the least-privilege ACLs (read source, write semantic + dead-letter, read own group); publish `valid-schedule.json` with a unique key | The keyed record reaches the semantic topic carrying `ai4work.pipeline.version: e2e-secure`; no cluster-level permission needed |
| **E2E-S2** | §9 | Start with a wrong SCRAM password | Process exits non-zero, log says `Authentication failed` |
| **E2E-S3** | §9, Q8, §7 | Start as a principal without the dead-letter topic ACL | Process exits non-zero with `TopicAuthorizationException` naming `semantic.dead-letter` — a provisioning error fails the deployment, not the first bad record |
| **E2E-M1** | §8.4 | Scrape `/metrics` of the secured instance | `sembus_*`, `kafka_consumer_fetch_manager_records_lag_max` and `jvm_*` present — the inputs of the chart's PrometheusRule and dashboard |

## 7. Reading the report

`e2e/reports/<UTC timestamp>/`:

| File | Content |
|---|---|
| `summary.md` | Overall PASS/FAIL, commit, image, and one row per scenario |
| `results.tsv` | The same rows, machine-readable |
| `rolling-upgrade.json` | E2E-12 detail: produced, delivered, duplicates, missing (with a sample), records per ontology version, tail versions |
| `surefire/` | JUnit XML and text reports for the functional suite |
| `functional.log`, `load-*.log`, `E2E-F*.log`, `stack.log` | Raw logs, including the pipeline's structured JSON logs |
| `topics.txt` | Topic configuration as provisioned |

A failing functional scenario shows its assertion message in `summary.md`;
the full stack trace is in `surefire/`.

## 8. Troubleshooting

| Symptom | Likely cause |
|---|---|
| `BUILD FAIL` | No network for Maven/image pulls on the first run — see `build.log` |
| `E2E-R pipeline ready FAIL` | Port 18080 in use, or the pipeline refused to start — `stack.log` has its log |
| Functional scenarios time out waiting for output | Pipeline crashed or is rebalancing; check `stack.log`. Timeouts are 60 s per scenario |
| `E2E-SUITE … no E2E scenario results` | The test runner never executed `EndToEndIT` (compile error — see `functional.log`) |
| `E2E-12` reports missing events | Genuine message loss — keep the stack (`--keep`) and inspect consumer-group offsets; `rolling-upgrade.json` lists a sample of missing order ids |

## 9. Exploring by hand

With `--keep`, the stack stays up. From the repository root:

```bash
docker compose -f e2e/docker-compose.e2e.yml -p sembus-e2e exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic mfg.schedule.output < <(tr -d '\n' < artefacts/tests/manufacturing/valid-schedule.json)

docker compose -f e2e/docker-compose.e2e.yml -p sembus-e2e exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic mfg.schedule.output.semantic --from-beginning --property print.headers=true

curl localhost:18080/artefacts
```

## 10. Extending the suite

- **A new scenario** is a new `@Test` in `EndToEndIT` with an `@Order`, a
  `@DisplayName` starting with its ID (`E2E-13 …`) and the spec clause it
  proves. The script picks it up automatically; add a row to §6 and to
  [spec-conformance.md](../spec-conformance.md).
- **A new route** needs its topics in the `topics` service, its fixtures
  under `artefacts/tests/<domain>/`, a golden `*.expected.ttl`, and E2E-01/02
  style scenarios for it.
- Always correlate by provenance headers (`KafkaHarness.outputFor`), never
  by "the latest record on the topic".
