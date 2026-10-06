<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Production deployment

How to take the semantic bus pipeline from the local `docker compose` stack
(see [docs/GUIDE.md](GUIDE.md)) to a production Kubernetes deployment:
publishing a real image, securing the Kafka connection, sizing and spreading
replicas for availability, wiring up monitoring, and rolling out an upgrade
safely. Everything below is additive on top of the base
[Helm chart](../deploy/helm/semantic-bus) — it changes *values*, not the
chart's templates, except where noted.

Several numbers here (resource sizing, replica count) are **placeholders**
pending the P2 benchmark the spec calls for (§8.1, Q6) — this document gets
you a correctly *shaped* deployment; it doesn't replace load-testing it.

---

## 1. Publish a real image

The chart's default `image.repository`/`image.tag`
(`ai4work/semantic-bus-pipeline:0.1.0`) are placeholders — nothing publishes
to that path. [`.github/workflows/release.yml`](../.github/workflows/release.yml)
does the real thing: on every `vX.Y.Z` tag push, it re-runs the mapping
staleness check and test suite, then builds and pushes the image to
`ghcr.io/<org>/ai4work-semantic-bus-pipeline`, tagged with the version,
`major.minor`, and the short commit SHA, and attaches a packaged Helm chart
(versioned to match) to the GitHub release.

```bash
git tag v1.0.0
git push origin v1.0.0
```

The image is built with `--build-arg PIPELINE_VERSION=<tag>`, which the
[Dockerfile](../Dockerfile) bakes in as `SEMBUS_PIPELINE_VERSION` — so the
image self-reports its own version on `/artefacts` and in the
`ai4work.pipeline.version` header (spec §4.3) even outside Kubernetes. The
Helm chart also sets this env var explicitly (from `image.tag`), which wins
in a Kubernetes deployment either way.

If you're not using GHCR, adapt the `docker/login-action` and image name in
that workflow — the build/test/tag logic doesn't change.

---

## 2. Secure the Kafka connection

Nothing in the pipeline is opinionated about *how* you authenticate to
Kafka (spec §9 leaves this to the platform-wide model) — it's a plain Kafka
Streams client, and any Kafka client property can be set through the escape
hatch in [`KafkaClientProperties`](../pipeline/src/main/java/eu/ai4work/semantic/config/KafkaClientProperties.java):

- A Java properties file at `SEMBUS_KAFKA_PROPERTIES_FILE`, or
- Individual `SEMBUS_KAFKA_<PROPERTY_IN_UPPER_SNAKE_CASE>` environment
  variables (e.g. `SEMBUS_KAFKA_SECURITY_PROTOCOL=SASL_SSL` →
  `security.protocol=SASL_SSL`).

The Helm chart wires the file form to a Kubernetes `Secret`:

```yaml
# values file, or --set at install time
kafka:
  bootstrapServers: "kafka.prod.svc:9092"
  existingSecret: "semantic-bus-kafka-client"   # Secret key: kafka.properties
```

See [`deploy/kafka-secret-example/kafka-client-secret.yaml`](../deploy/kafka-secret-example/kafka-client-secret.yaml)
for the exact shape expected (a SASL_SSL/SCRAM-SHA-512 example) — it's an
example only, not applied by anything; create the real Secret from your
actual credentials, e.g. via `kubectl create secret generic ... --from-file`
or your cluster's secrets manager (External Secrets Operator, Vault, etc.),
never by committing `stringData` to the repo.

**Tested against a secured broker.** The E2E suite's secured phase runs the
image against a SASL_PLAINTEXT / SCRAM-SHA-512 listener with the ACL set
proposed for Q8. The principal may only:

- read and describe the source topic;
- write and describe the semantic and dead-letter topics;
- read its own consumer group.

The phase checks three things:

- enrichment works through `SEMBUS_KAFKA_PROPERTIES_FILE` (E2E-S1);
- a wrong password stops startup with `Authentication failed` (E2E-S2);
- a missing dead-letter ACL stops startup with `TopicAuthorizationException`
  (E2E-S3), not a running process that fails on its first bad record.

Those ACLs are the minimum; no cluster-level permission is needed. The
setup is in `e2e/docker-compose.e2e.yml` and `e2e/secure/`. TLS itself (`SASL_SSL`)
only adds the truststore properties.

For **mTLS** instead of SASL, the same mechanism applies — a properties file
with `security.protocol=SSL`, `ssl.keystore.location`/`ssl.keystore.password`,
`ssl.truststore.location`/`ssl.truststore.password` — but you'll need to
extend the chart's `kafka-properties` volume to also carry the keystore/
truststore files (the chart as shipped mounts exactly one properties file;
adding a second Secret key or a separate Secret for the keystores is a small
`templates/deployment.yaml` change, not a new mechanism).

For one-off, non-secret tuning (e.g. `client.dns.lookup`), skip the Secret
entirely:

```yaml
kafka:
  extraProperties:
    client.dns.lookup: use_all_dns_ips
```

---

## 2a. Provision topics before rolling out

The pipeline never creates topics (spec §7) and, by default, **refuses to
start** if any source, semantic or dead-letter topic of an enabled route is
missing — in Kubernetes that shows up as a CrashLoopBackOff whose log names
the missing topics. Create them first, with explicit retention (Q7: the
dead-letter topic should outlive the semantic one, because it is acted on
by hand) and with the semantic topic's partition count equal to the
source's if per-key ordering matters end to end. `e2e/docker-compose.e2e.yml`
(`topics` service) is a working example. `SEMBUS_VERIFY_TOPICS=false`
disables the check; `SEMBUS_TOPIC_VERIFY_TIMEOUT_SECONDS` bounds it.

**Record size.** Real scheduler output is large: FBK's 500-order example
becomes 156 KB of compact JSON-LD (328 KB pretty-printed; findings F11).
`output.maxRecordBytes` (`SEMBUS_MAX_RECORD_BYTES`, default 1,000,000) caps
what the pipeline produces: a larger semantic document is dead-lettered with
the size in its reason, and dead-letter envelopes degrade rather than grow
past it. The pipeline raises its producer's `max.request.size` to match.
To raise the limit, also raise `max.message.bytes` on the semantic and
dead-letter topics (and the brokers' `message.max.bytes` if needed), and
consumers' `max.partition.fetch.bytes`. Keep `output.jsonldPretty: false`.

## 3. Size and spread replicas

**Replica count** must not exceed the partition count of the busiest source
topic (spec §7) — Kafka Streams assigns partitions across instances itself,
and instances beyond the partition count sit permanently idle. This chart
does not compute or enforce that; set `replicaCount` deliberately once the
real topic's partition count is known.

**Do not autoscale on CPU/memory** (no HPA is included). A Kafka Streams
consumer group is partition-bound, not request-bound — an HPA would either
do nothing (already at the partition ceiling) or add idle instances, and it
adds rebalancing churn for no throughput gain. If per-partition load varies
enough to matter, re-partition the source topic instead.

**Spread replicas across nodes/zones** so one node or zone loss doesn't take
out every instance of a route at once (spec §8.2 — this is the "single point
of failure" mitigation, made concrete):

```yaml
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: topology.kubernetes.io/zone
    whenUnsatisfiable: ScheduleAnyway
    labelSelector:
      matchLabels:
        app.kubernetes.io/name: <your-release-name>   # must match the Helm release name
```

**Set a PodDisruptionBudget** so a voluntary disruption (node drain,
cluster upgrade) can't take every replica down simultaneously:

```yaml
podDisruptionBudget:
  enabled: true
  minAvailable: 2   # < replicaCount
```

`deploy/helm/semantic-bus/values-production.yaml` bundles reasonable
starting points for all of this — use it as `-f values-production.yaml`
alongside the base `values.yaml`, not as a replacement for either.

---

## 4. Availability and rollout

- **Rolling upgrade, zero unavailable capacity:** the chart's default
  `updateStrategy` (`maxUnavailable: 0, maxSurge: 1`) means a new version's
  pod comes up *before* an old one is torn down. Old and new pods run side
  by side briefly — this is exactly the mixed-version window S10/S11 design
  for: the ontology/mapping/shapes version travels in message headers, so
  consumers (and the pipeline instances themselves) can tell which version
  produced which record.
- **Graceful shutdown:** `terminationGracePeriodSeconds: 60` gives the
  application's own shutdown hook (`Main.java`, up to a 30s
  `streams.close()`) room to finish before Kubernetes sends `SIGKILL`. Don't
  lower this below ~40s.
- **Demonstrated, not just designed:** end-to-end scenario E2E-12 runs
  exactly this procedure under load — a second instance with a new ontology
  version joins, the old one is stopped mid-stream — and verifies that all
  3,000 events arrive, both versions appear in the headers during the
  window, and only the new version processes the tail
  ([testing/results/](testing/results/)).
- **No hot artefact reload — ever** (S10). A new ontology/mapping/shapes
  version is a new image (or a new ConfigMap in `artefacts.source: configMap`
  mode) and a rollout, never a config change to a running pod.
- **Failure isolation from the source topics** (spec §8.2): if every
  instance is down, the source topics simply retain messages and the
  semantic topics lag — nothing is lost, and existing consumers of the
  original topics are unaffected (S14).

---

## 5. Monitoring

Set `serviceMonitor.enabled: true` if a Prometheus Operator is watching the
namespace — it scrapes `/metrics` on the interval you set (default 30s).
Without the Operator, point any Prometheus-compatible scraper at
`http://<service>:8080/metrics` directly.

Metrics worth alerting on (see [docs/GUIDE.md §2.4](GUIDE.md#24-observability)
for the full list and confirmed names):

| Signal | Why it matters |
|---|---|
| `sembus_records_dead_lettered_total{route=...}` rate | A sustained rise usually means either a producer regression or a shape that's too strict — either way, spec §9's replay loop (Q9) needs a human, so this should page someone, not just log |
| `sembus_records_consumed_total` flat while the source topic has lag | The pipeline stopped processing (check `/healthz`/`/readyz` and pod state) |
| `sembus_records_consumed_total` minus `sembus_records_mapped_total` rising | Records failing at the mapping stage — usually a producer-side format change |
| `sembus_serialization_duration_seconds` p99 | The dominant per-record cost (findings F5) — watch it first when latency moves |
| `sembus_validation_duration_seconds` p99 | Spec §8.1 flags SHACL throughput as uncharacterised; a creeping p99 is the early signal that benchmarking (P2) needs to happen sooner |
| `sembus_build_info` label changes | Confirms a rollout actually picked up the new artefact versions — cross-check against the `/artefacts` endpoint after any deploy |

**Shipped alerts and dashboard** (both on in `values-production.yaml`, both
need the Prometheus Operator / Grafana sidecar):

- `prometheusRule.enabled` renders a `PrometheusRule` with
  `SemanticBusDown` (critical), `SemanticBusDeadLetterRatioHigh` (per route
  and stage, `prometheusRule.deadLetterRatioWarning`, default 5 %),
  `SemanticBusConsumerLagHigh` (`kafka_consumer_fetch_manager_records_lag_max`,
  `prometheusRule.consumerLagWarning`), `SemanticBusSlowProcessing` (p99
  map + validate) and `SemanticBusMixedArtefactVersions` (S10: two artefact
  versions for over 30 minutes means a stuck rollout). The thresholds are
  starting points until Q6 sets targets. CI checks the rendered rules with
  `promtool`.
- `grafanaDashboard.enabled` renders a ConfigMap labelled
  `grafana_dashboard: "1"` with a dashboard (records per stage, dead-letter
  ratio, p99 per stage, consumer lag, heap, artefact versions in use).
- Pods carry the Kubernetes recommended `app.kubernetes.io/*` labels and,
  unless `metrics.scrapeAnnotations: false`, `prometheus.io/*` annotations
  for annotation-based discovery (the D4.8 inspection environment).

The pipeline exports JVM (`jvm_*`, `process_*`) and Kafka client metrics
(`kafka_consumer_*`, `kafka_producer_*`, `kafka_stream_*`) next to its own
`sembus_*` ones.

`/healthz` and `/readyz` back the liveness/readiness probes already in the
chart; hook them into your existing uptime checks too if you have any that
work outside Kubernetes' own probing.

---

## 6. Network policy

`networkPolicy.enabled: true` locks the pod down to: inbound on the admin
port only (for probes/scrapers — nothing else listens), and outbound to DNS
plus the Kafka ports declared in `networkPolicy.kafkaPorts` (default
`9092, 9093`). Add rules for the optional knowledge-graph sink (P4) if/when
that's deployed — it isn't covered here, since it isn't implemented yet
(see [`deploy/kafka-connect/README.md`](../deploy/kafka-connect/README.md)).

This requires a CNI that enforces `NetworkPolicy` (Calico, Cilium, etc.) —
it's silently a no-op otherwise, so verify it's actually being enforced in
your cluster before relying on it.

---

## 7. Pulling it together

```bash
kubectl create secret generic semantic-bus-kafka-client \
  --from-file=kafka.properties=./kafka.properties   # your real credentials, not committed

helm install semantic-bus deploy/helm/semantic-bus \
  -f deploy/helm/semantic-bus/values.yaml \
  -f deploy/helm/semantic-bus/values-production.yaml \
  --set image.repository=ghcr.io/<org>/ai4work-semantic-bus-pipeline \
  --set image.tag=1.0.0 \
  --set kafka.bootstrapServers=<cluster-bootstrap>:9092 \
  --set kafka.existingSecret=semantic-bus-kafka-client

kubectl rollout status deployment/semantic-bus
curl http://<service>:8080/artefacts   # confirm the expected artefact versions and routes
```

## What's deliberately not here

- **The Kafka cluster itself** — out of scope for SEM-01 (spec §1); this
  document assumes one already exists and is reachable.
- **The optional knowledge-graph layer** (triplestore, sink connector) — P4,
  not yet implemented (see [`deploy/kafka-connect/README.md`](../deploy/kafka-connect/README.md)).
  Its production deployment will get its own section here once it exists.
- **Multi-cluster / DR** — spec §13 explicitly puts federated/multi-cluster
  processing out of scope for v1.
