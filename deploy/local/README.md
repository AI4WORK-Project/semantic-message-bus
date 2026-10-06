<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Local deployment (Docker Desktop Kubernetes)

Runs the pipeline with the production Helm chart against a single-node Kafka
in namespace `sembus`. Development only: one broker, PLAINTEXT, no ACLs.
Pass `--context docker-desktop` / `--kube-context docker-desktop` explicitly
so nothing lands on another cluster in your kubeconfig.

```bash
TAG=0.4.0-$(git rev-parse --short HEAD)
docker build --build-arg PIPELINE_VERSION=$TAG -t ai4work/semantic-bus-pipeline:$TAG .

kubectl --context docker-desktop create namespace sembus
kubectl --context docker-desktop -n sembus apply -f deploy/local/kafka.yaml
kubectl --context docker-desktop -n sembus rollout status statefulset/kafka
kubectl --context docker-desktop -n sembus apply -f deploy/local/kafka-topics.yaml
kubectl --context docker-desktop -n sembus wait --for=condition=complete job/kafka-topics

helm --kube-context docker-desktop upgrade --install semantic-bus deploy/helm/semantic-bus -n sembus \
  -f deploy/local/values-local.yaml --set image.tag=$TAG
```

The node uses Docker's own engine, so the locally built image is used as is
(`pullPolicy: Never`). After a rebuild under a new tag, re-run the `helm`
line with that tag.

## Try it

```bash
kubectl --context docker-desktop -n sembus port-forward deploy/semantic-bus 18090:8080   # /readyz, /artefacts, /metrics

# Produce a schedule (one line per record)
tr -d '\n' < artefacts/tests/manufacturing/valid-schedule.json | \
  kubectl --context docker-desktop -n sembus exec -i kafka-0 -- \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic mfg.schedule.output

# Read the semantic topic (and semantic.dead-letter the same way)
kubectl --context docker-desktop -n sembus exec kafka-0 -- \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic mfg.schedule.output.semantic --from-beginning --property print.headers=true
```

## Remove

```bash
helm --kube-context docker-desktop uninstall semantic-bus -n sembus
kubectl --context docker-desktop delete namespace sembus   # also deletes Kafka's data volume
```
