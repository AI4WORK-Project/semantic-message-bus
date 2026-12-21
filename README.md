<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# AI4Work Semantic Bus

Implementation of **SEM-01 — Semantic Enhancement of the AI4Work Kafka
Message Bus** (AI4Work, GA 101135990): a Kafka Streams application that maps
messages on existing topics to ontology-typed JSON-LD, validates them with
SHACL, and publishes conformant events to a new semantic topic — quarantining
anything non-conformant, with a full validation report, to a dead-letter
topic. Original topics and their consumers are never touched.

**Start here, by what you're trying to do:**

| I want to... | Read |
|---|---|
| Understand what's actually built | [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) |
| Run it, use it, or extend it | [docs/GUIDE.md](docs/GUIDE.md) |
| Deploy it to production | [docs/PRODUCTION.md](docs/PRODUCTION.md) |
| Contribute code, mappings, or shapes | [CONTRIBUTING.md](CONTRIBUTING.md) |
| Add a new source topic to be enriched | [docs/adding-producers.md](docs/adding-producers.md) |
| Consume an enriched semantic topic | [docs/adding-consumers.md](docs/adding-consumers.md) |
| Add or change a SHACL constraint | [docs/semantic-validations.md](docs/semantic-validations.md) |
| See measured throughput/latency | [docs/benchmarks/](docs/benchmarks/) |
| Check what the spec requires vs. what's built and tested | [docs/spec-conformance.md](docs/spec-conformance.md) |
| Run the end-to-end test against a real Kafka broker | [docs/testing/E2E-TEST-PLAN.md](docs/testing/E2E-TEST-PLAN.md) — `./e2e/run-e2e.sh` |
| Check the manufacturing route against the scheduler's real contract | [docs/testing/fbk-contract.md](docs/testing/fbk-contract.md) — `tools/check-fbk-contract.sh` |
| See which decisions are still open, and who owns them | [docs/open-questions-plan.md](docs/open-questions-plan.md) |

See [SEM-01_Kafka_Semantic_Enhancement_spec.md](docs/SEM-01_Kafka_Semantic_Enhancement_spec.md)
for the full specification this repository implements, and
[docs/findings.md](docs/findings.md) for gaps discovered during
implementation (SEM-01 Annex A not matching the scheduler's real output,
fields RML cannot map, placeholder ontology terms, a serialization
performance finding from the P2 benchmark) that need an owner decision
before pilot use. The manufacturing route maps FBK's real scheduler
contract, checked in CI ([docs/testing/fbk-contract.md](docs/testing/fbk-contract.md)).

## Status

P0 and P1 are complete; the P2 rolling-upgrade criterion and the P3
consumer criterion are demonstrated end to end (see
[docs/spec-conformance.md](docs/spec-conformance.md) for every requirement
and the test behind it). The automated end-to-end suite
(`./e2e/run-e2e.sh`, 25 checks against a real Kafka broker, including a
SASL/SCRAM + ACL phase) last passed in full on 2026-12-17, on release
v1.0.0 and FBK's real contract — [docs/testing/results/](docs/testing/results/).

The ontologies in [artefacts/ontologies/](artefacts/ontologies/) are a
**minimal placeholder subset** (TTS's D4.1 deliverable is out of scope for
this repository — see spec §1) sufficient to build and test the pipeline.
Replace them wholesale once the authoritative `msws.ttl`/`sws.ttl` land; see
[docs/findings.md](docs/findings.md) F3.

## Repository layout

```
artefacts/          Ontologies, RML mappings, SHACL shapes, routing registry (S13)
  ontologies/        Placeholder SWS/MSWS subset (F3) — replace with TTS's D4.1 deliverable
  mappings/          YARRRML source (authored) + compiled RML Turtle (loaded by the pipeline)
  shapes/            SHACL shapes per mapped domain
  context/           JSON-LD @context used to compact the pipeline's output
  routing.yaml       Topic -> artefact bindings (S14): topics not listed here are never touched
  manifest.yaml      Pinned artefact versions for this release (S10)
  tests/manufacturing/  Sample payloads used by the pipeline's unit tests
pipeline/            The Kafka Streams application (Java 21, Maven)
demo/                Demo console: send schedules, watch them published or quarantined
deploy/
  helm/semantic-bus/  Helm chart for Kubernetes deployment
  local/               Single-broker Kafka and values for Docker Desktop Kubernetes
  kafka-connect/       Placeholder for the optional knowledge-graph sink (P4)
docs/
  ARCHITECTURE.md     What is built: components, data flow, phase status
  GUIDE.md            How to run, use, and extend the pipeline
  PRODUCTION.md       Production deployment: security, sizing, availability
  adding-producers.md How to onboard a new source topic
  adding-consumers.md How to consume an enriched semantic topic
  semantic-validations.md  Deep SHACL reference: cookbook, testing, governance
  benchmarks/         P2 throughput/latency benchmark reports
  adr/                Architecture decision records
  runbooks/           Operational runbooks (replay, rolling upgrade)
  findings.md         Gaps and decisions discovered during implementation
  open-questions-plan.md  Open questions (Q1–Q17, Q-N*): defaults, proposals, owners
  spec-conformance.md Requirement-by-requirement status and evidence
  testing/            E2E test plan, FBK contract check, recorded results
e2e/                  End-to-end stack, orchestration script, result parser
tools/
  compile-mappings.sh  YARRRML -> RML compiler (and CI staleness check)
  run-benchmark.sh     P2 mapping/validation/serialization benchmark runner
  check-fbk-contract.sh  Fixtures and mapping vs FBK's real scheduler contract (pinned)
docker-compose.yml    Local single-broker dev/demo stack
Dockerfile            Multi-stage build: Maven -> minimal JRE runtime image
```

## Building

Requires Docker (build and tests run in containers; no local JDK/Maven
needed). A JDK 21 + Maven 3.9 toolchain works identically if you have one.

```bash
# Compile the YARRRML mappings to RML (only needed after editing a .yarrrml.yml)
./tools/compile-mappings.sh

# Build and run the test suite (manufacturing case, routing registry, topology)
docker run --rm -v "$PWD":/repo -w /repo/pipeline maven:3.9-eclipse-temurin-21 mvn -B test

# Package the shaded application jar
docker run --rm -v "$PWD":/repo -w /repo/pipeline maven:3.9-eclipse-temurin-21 mvn -B -DskipTests package

# Build the runtime container image
docker build -t ai4work/semantic-bus-pipeline:dev .
```

## Running locally

```bash
docker compose up --build -d      # broker, topic provisioning, pipeline

docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic mfg.schedule.output \
  < <(tr -d '\n' < artefacts/tests/manufacturing/valid-schedule.json)

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic mfg.schedule.output.semantic --from-beginning

curl localhost:8080/artefacts   # pinned artefact versions and wired routes (P0 exit criterion)
curl localhost:8080/metrics     # Prometheus metrics (§8.4)
```

The pipeline refuses to start if a topic it needs is missing or the artefact
set is inconsistent — see [GUIDE.md §1.5](docs/GUIDE.md#15-what-makes-the-pipeline-refuse-to-start).
For the automated end-to-end suite: `./e2e/run-e2e.sh`.

## Deploying

```bash
helm install semantic-bus deploy/helm/semantic-bus \
  --set image.repository=<registry>/ai4work/semantic-bus-pipeline \
  --set image.tag=<version> \
  --set kafka.bootstrapServers=<cluster-bootstrap>:9092
```

See [deploy/helm/semantic-bus/values.yaml](deploy/helm/semantic-bus/values.yaml)
for all configuration knobs (Q11 — deployment sizing is left conservative and
should be tuned per §8.1 benchmarking before pilot use).

**→ [docs/PRODUCTION.md](docs/PRODUCTION.md)** — publishing a real image,
securing the Kafka connection (mTLS/SASL), sizing and spreading replicas,
PodDisruptionBudget/NetworkPolicy/ServiceMonitor, and a safe rolling-upgrade
procedure. `deploy/helm/semantic-bus/values-production.yaml` is the
matching values overlay.

**Locally:** [deploy/local/README.md](deploy/local/README.md) deploys the bus with its own
Kafka on Docker Desktop's Kubernetes.

## Demo console

[demo/](demo/) is a small web page for showing the bus to people. Plan a schedule with
FBK's **Human-aware Task Planning**, or edit one to break it, send it, and watch it come out
published (JSON-LD, summarised in plain words) or quarantined (the violated rules, in plain
words). It also shows messages sent from outside the console. The run sheet is in
[demo/README.md](demo/README.md). It runs on Docker Desktop's Kubernetes.

## Routes shipped with the bus

| Route | Source topic | On by default |
| --- | --- | --- |
| `manufacturing-schedule` | `mfg.schedule.output` (FBK manufacturing scheduler solution) | yes |
| `agriculture-box-transport` | `agri.box.requests` (harvest-box transport request, the Sliding Work Sharing agriculture inputs) | no |

A route that is off needs no topics. To switch one on, create its three topics (source,
semantic, dead-letter) and set `SEMBUS_ENABLE_ROUTES` to its id, for example
`SEMBUS_ENABLE_ROUTES=agriculture-box-transport`. The agriculture message format is in
[artefacts/tests/agriculture/valid-box-request.json](artefacts/tests/agriculture/valid-box-request.json).

## Onboarding a new source topic

1. Author a YARRRML mapping under `artefacts/mappings/<domain>/` and SHACL
   shapes under `artefacts/shapes/<domain>/` (spec §4.1, §5.1).
2. Run `./tools/compile-mappings.sh` to produce the RML Turtle.
3. Add a route to `artefacts/routing.yaml` (spec §4.2). A topic absent from
   this file is never subscribed (S14) — this is the only step that changes
   what the pipeline touches.
4. Add sample payloads under `artefacts/tests/<domain>/` and a test exercising
   them (see `ManufacturingCaseTest` or `AgricultureCaseTest` for the pattern).
5. Bump `artefacts/manifest.yaml` and redeploy (S10 — no hot reload).

## Key design decisions

The full decisions log is spec §3 (S1–S15); the ones most visible in the code:

- **Declarative mapping (S3):** the pipeline contains no per-domain mapping
  code. `RmlMappingEngine` executes whatever RML the route points at.
- **No reasoning on the hot path (S4):** `ShapeValidator` does cardinality/
  datatype/class-membership SHACL only; the optional knowledge-graph layer
  (not yet implemented — P4) is where materialisation happens.
- **Deterministic, replay-stable IRIs, no blank nodes (S7):** enforced both by
  the mapping's subject-map templates and, defensively, by
  `OutputInvariants.requireNoBlankNodes`.
- **Dead-letter with full report (S9):** `DeadLetterEnvelope` carries the
  original payload, the mapped JSON-LD (if mapping succeeded), the failing
  stage, and the SHACL report in Turtle — enough to fix and replay without
  re-reading the source topic.
- **Versioned redeployment, not hot reload (S10):** `ArtefactManifest` is
  loaded once at startup; there is no code path that re-reads an artefact
  while the process runs.

## Licence

MIT — Copyright (c) 2026 Unparallel Innovation, Lda. See [LICENSE](LICENSE).
Every file carries an SPDX header; JSON files, which cannot hold comments,
are covered by [REUSE.toml](REUSE.toml). The SEM-01 specification in
`docs/` is the project's document and is not covered by this licence.

## Funding

<img src="assets/eu-funded.png" alt="Funded by the European Union" width="300">

This project has received funding from the European Union’s Horizon Europe research and innovation programme under Grant Agreement No 101135990. The website reflects only the view of the author(s) and the Commission is not responsible for any use that may be made of the information it contains.
