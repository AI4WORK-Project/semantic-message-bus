<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Demo console

A page that sends schedules to the semantic bus and shows, for each message,
whether it was **published** as linked data or **quarantined** with the reasons
in plain language — including messages sent from outside the page. Design:
[docs/superpowers/specs/2026-10-06-demo-console-design.md](../docs/superpowers/specs/2026-10-06-demo-console-design.md).

Runs next to the local deployment of [deploy/local/](../deploy/local/README.md)
(Kafka + pipeline in namespace `sembus`, Docker Desktop Kubernetes), with
**Human-aware Task Planning** (FBK's `manufacturing-scheduler`) as `htp-planner`.

**Kafka login.** Locally the console connects without logging in. To log in (e.g. to a Kafka that
requires SCRAM-SHA-512), set all four of
`KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT`, `KAFKA_SASL_MECHANISM=SCRAM-SHA-512`,
`KAFKA_SASL_USERNAME` and `KAFKA_SASL_PASSWORD` (from a Secret); the producer and
the consumer both use them.

## Build and deploy

```bash
# Human-aware Task Planning, from FBK's repository at the pinned commit
git clone https://github.com/AI4WORK-Project/manufacturing-scheduler.git /tmp/htp
git -C /tmp/htp checkout f8b638d && docker build -t htp-planner:f8b638d /tmp/htp

# The console (from the repository root)
docker build -f demo/Dockerfile -t sembus-demo:latest-local .
kubectl --context docker-desktop -n sembus apply -f demo/k8s.yaml
kubectl --context docker-desktop -n sembus rollout restart deploy/sembus-demo   # after a rebuild
```

Open it:

```bash
kubectl --context docker-desktop -n sembus port-forward svc/sembus-demo 8088:80
```

then <http://localhost:8088>.

## Before the demo

1. Docker Desktop running; `kubectl --context docker-desktop -n sembus get pods` shows
   `kafka-0`, `semantic-bus-…`, `htp-planner-…`, `sembus-demo-…` all `Running`.
2. Port-forward running; the three dots in the page header are green.
3. `demo/smoke.sh` ends with `Demo smoke test passed`.
4. The smoke test clears the console when it ends, so the page starts empty
   (it also clears any page already open). To clear by hand:
   `curl -X POST localhost:8088/api/clear`.

## The 2-minute script

1. **Plan** — "Plan with Human-aware Task Planning". The real planner solves a
   10-order instance; the schedule goes to Kafka and the card turns green:
   *Published*, with counts and readable facts. *"The scheduler's output is now
   linked data any partner tool can query."*
2. **Break it** — open "Ideas to break it", apply one in the editor (e.g. set the
   drawer that holds box B to `"enabled": false`), **Send**. The card turns red:
   *Quarantined*, with the problem in plain words. *"The JSON is still valid —
   only the semantic checks catch it, and the original is kept for repair."*
3. **Fix it** — **Reset**, **Send**: *Published* again.

If asked whether it is really Kafka: open "Send from a terminal" and run the
command shown, from the repository root. The message appears as *external*
with its outcome.

Fallbacks: if planning fails, "Ready-made messages → Pre-planned schedule";
"Broken schedule" / "Corrected schedule" replace steps 2–3 without editing.

## Tests

```bash
docker run --rm -v "$PWD":/repo -w /repo/demo python:3.12-slim \
  sh -c 'pip install -q -r requirements-dev.txt && pytest -q tests'
```

Unit tests run against output captured from the real pipeline
(`tests/fixtures/`). `smoke.sh` checks the deployed console end to end.
