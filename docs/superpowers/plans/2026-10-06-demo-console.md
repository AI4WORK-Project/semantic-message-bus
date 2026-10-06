<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Demo console Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A local web console that sends scheduler messages to the bus and shows, per message, whether it was published (with a plain summary) or quarantined (with plain-language violations), including messages sent from outside the demo.

**Architecture:** One Python service (`sembus-demo`) — FastAPI for the page and API, a background Kafka thread that produces and consumes the source, semantic and dead-letter topics, and a correlator that joins outputs to inputs by `(partition, offset)` and fans events out over SSE. Pure functions turn JSON-LD and SHACL reports into plain language. FBK's scheduler runs beside it as `htp-planner`.

**Tech Stack:** Python 3.12, FastAPI + uvicorn, confluent-kafka, rdflib, httpx, pytest; plain HTML/CSS/JS; Kubernetes on Docker Desktop.

**Spec:** `docs/superpowers/specs/2026-10-06-demo-console-design.md`

## Global Constraints

- Planner name in all user-facing text: "Human-aware Task Planning".
- Planner call: `POST http://htp-planner:5000/schedule?time_limit=10`, client timeout 15 s.
- Outcome wait before "No result yet": 15 s. SSE replays the last 20 messages on connect.
- Consumer: own group id, starts at the latest offset; the demo writes only to `mfg.schedule.output`, only on a send.
- No external CDN; the page works offline. English text.
- Namespace `sembus`, context `docker-desktop`, images built locally, `imagePullPolicy: Never`.
- Every new file carries the SPDX header (MIT, Unparallel Innovation, Lda.); JSON files are covered by REUSE.toml.
- The pipeline, its chart and artefacts are not changed.

## Review Focus

- Text that is not JSON sent from the editor → must still be sent and come back quarantined at stage `mapping` (test in Task 1 on the mapping fixture, Task 2 on the correlator).
- An outcome arriving before the input is seen by the consumer (topics read independently) → the join must still pair them (Task 2 test: outcome first, input second).
- `sh:equals` reports a violation twice → shown once (Task 1 test).
- An editor payload that is JSON but not a schedule (e.g. `{}`) → hints must not crash; empty list (Task 1 test).
- Browser reloads mid-demo → recent messages replayed, no duplicates in the timeline (Task 2 test on replay buffer keyed by partition/offset).

---

### Task 1: Plain-language descriptions (`demo/app/describe.py`)

**Files:** Create `demo/app/__init__.py`, `demo/app/describe.py`, `demo/tests/test_describe.py`; fixtures already in `demo/tests/fixtures/` (real pipeline output captured 2026-10-06).

**Produces:**
- `entity_words(iri: str) -> str` — `…/drawer/4` → "Drawer 4", `…/fillingtask/105` and `…/order/105` → "Order 105", `…/boxtype/A` → "Box type A", `…/replenishtask/17/drawer-1` → "Replenishment of drawer 1 at order 17", `…/operator/0` → "Operator 0"; unknown → last path segment.
- `violations(envelope: dict) -> list[dict]` — `[{"entity": str, "message": str}]`, deduplicated, sorted by entity; validation stage parses `validationReport` with rdflib; mapping stage returns one item `{"entity": "Message", "message": <first sentence of failureReason>}`.
- `summary(jsonld: dict) -> dict` — `{"counts": {"orders", "operators", "drawers_in_use", "replenishments"}, "facts": [str, ≤5]}`; facts like "Order 101 → operator 0, box A", "Drawer 1 holds box A", "Replenish drawer 1 with box A at order 103".
- `break_hints(payload_text: str) -> list[str]` — from a schedule's `drawer_box_mapping`, `drawers`, `operator_order_lists`, `boxes`; `[]` if not a schedule.

- [ ] Write tests: each `entity_words` case; `violations` on `dlq-invalid-schedule.json` = 4 distinct items incl. ("Drawer 3", "An enabled drawer…") and the replenishment reported once; on `dlq-infeasible-drawers.json` = 4 incl. ("Box type F", …); on `dlq-not-json.json` = 1 item, stage mapping; `summary` on `semantic-planned.jsonld` = 10 orders, 2 operators, 3 drawers in use, 2 replenishments, 5 facts; `break_hints` on `presets/pre-planned.json` non-empty and mentioning a real drawer; on `"{}"` and `"not json"` = `[]`.
- [ ] Run `pytest demo/tests -q` → fails (module missing).
- [ ] Implement; run → pass. Commit.

### Task 2: Correlator (`demo/app/correlator.py`)

**Produces:** `class Correlator` (thread-safe):
- `mark_sent(partition: int, offset: int)` — remember as *demo*.
- `on_input(partition, offset, payload: bytes, ts: float) -> dict` — event `{"type": "input", "key": "p-o", "origin": "demo"|"external", "payload": str, "ts"}`.
- `on_published(partition, offset, value: bytes, headers: dict) -> dict` and `on_quarantined(partition, offset, envelope: dict, headers: dict) -> dict` — event `{"type": "outcome", "key", "outcome": "published"|"quarantined", "stage", "summary"|"violations", "details": {...}}`.
- `recent() -> list[dict]` — last 20 messages as their latest input + outcome events, oldest first, one entry per key.
- `subscribe() -> queue.Queue`, `unsubscribe(q)`; every event is put on every subscriber queue.

- [ ] Tests: sent-then-input → origin demo; unknown input → external; outcome before input still yields both events and `recent()` pairs them; recent caps at 20 and has no duplicate keys; not-JSON input payload is kept as text.
- [ ] Implement; tests pass. Commit.

### Task 3: Service (`demo/app/main.py`, `demo/app/bus.py`)

**Consumes:** Task 1 and 2. **Produces:** the API in the spec.

- `bus.py`: `Bus(bootstrap, correlator)` with `send(data: bytes) -> (partition, offset)` (sync, delivery report, 10 s) and `start()` running one consumer thread on the three topics (`auto.offset.reset=latest`, group `sembus-demo-<random>`), dispatching to the correlator by topic; source partition/offset from `ai4work.source.*` headers (semantic) or `envelope.source` (dead letter).
- `main.py`: `GET /` static page; `GET /api/presets` (instance, pre-planned, broken = `invalid-schedule.json`, corrected = `valid-schedule.json`, not-json = `this is not a schedule`); `POST /api/plan`; `POST /api/send` (raw body); `GET /api/hints` (POST body → `break_hints`); `GET /api/events` SSE (replay `recent()`, then live, 15 s keep-alive comments); `GET /api/status` (`SEMBUS_PIPELINE_URL/readyz`, planner TCP reachability). Env: `KAFKA_BOOTSTRAP`, `PLANNER_URL`, `SEMBUS_PIPELINE_URL`, `PRESETS_DIR`, `FIXTURES_DIR`.
- [ ] Test: FastAPI TestClient with a fake bus — `/api/send` returns partition/offset; `/api/plan` with a mocked planner returning 400 gives 502 with the planner's message.
- [ ] Implement; tests pass. Commit.

### Task 4: Page (`demo/static/index.html`)

Header with status dots; left: Plan button, editor (syntax indicator, Send, Reset), "ideas to break it" (fetched from `/api/hints` on editor change, debounced), "Send from a terminal" (command text), preset buttons; right: result card (waiting / published / quarantined / no result after 15 s / planning failed), Technical details toggle; bottom: timeline + counters. EventSource with auto-reconnect; timeline keyed by `key`.

- [ ] Build; check in the browser against the deployed service (Task 5). Commit.

### Task 5: Package, deploy, verify

**Files:** `demo/requirements.txt`, `demo/Dockerfile` (build context = repo root, copies `demo/` and `artefacts/tests/manufacturing/`), `demo/k8s.yaml` (`htp-planner` + `sembus-demo` Deployments/Services), `demo/smoke.sh`, `demo/README.md` (build, deploy, pre-demo check, 2-minute script, terminal command).

- [ ] Tag the planner image `htp-planner:f8b638d` (built from FBK `manufacturing-scheduler` at `f8b638d`; README has the build command).
- [ ] Build `sembus-demo:<short sha>`, apply `k8s.yaml`, wait for rollout.
- [ ] `demo/smoke.sh`: plan → published; each preset → expected outcome; external message via `kafka-console-producer` → shown as external with outcome. All within 15 s.
- [ ] Rehearse the 3-step story in the browser. Commit.
