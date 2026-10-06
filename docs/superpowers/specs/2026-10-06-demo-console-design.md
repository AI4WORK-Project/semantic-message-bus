<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Demo console — design

**Date:** 2026-10-06 · **For:** live demo at the project status presentation, 2026-10-07

## Purpose

A short (about 2 minutes) live demonstration, for project partners and
reviewers, of what the semantic bus does: a real schedule from
**Human-aware Task Planning** (FBK's scheduler) becomes linked, ontology-typed
data; a schedule with planning errors is quarantined with a reason anyone can
read; fixing it makes it pass. It sits between slides and other demos, so it
must be focused, quick to operate, and reliable offline once deployed.

Not a goal: a general Kafka tool, free-form exploration, or anything the
pipeline itself depends on. The pipeline, its Helm chart and its artefacts are
not changed.

## The story on stage

1. **Plan** — "Plan with Human-aware Task Planning" solves a small built-in
   instance (10 orders, 2 operators, 4 drawers, 3 box types) with the real
   solver and sends the result to `mfg.schedule.output`. The result card turns
   green: **Published**, with a plain summary and a few readable facts.
2. **Break it** — "Edit and send" opens the same schedule in an editor; the
   presenter introduces an error by hand (e.g. disables a drawer that holds a
   box, maps box A (L) to an M drawer, lists an order under both operators)
   and sends it. The card turns red: **Quarantined**, with each problem in
   plain words.
3. **Fix it** — Reset (or undo the edit) and send again: **Published**.

**Back-up: "is this really Kafka?"** If asked, the presenter sends a message
from a terminal with Kafka's own `kafka-console-producer` (a ready-to-paste
command in `demo/README.md`, also shown in the page's "Send from a terminal"
hint). The message appears on the page like any other, labelled *external*,
and its outcome follows the same way: the page shows every message on the
source topic, whoever produced it.

Presets are the safety net if live editing or the solver misbehaves:
*Pre-planned schedule* (the solver's output, stored), *Broken schedule*
(`invalid-schedule.json`), *Corrected schedule* (`valid-schedule.json`),
*Not JSON* (quarantined at the mapping stage).

## Page (one screen)

- **Header:** title, and a status dot for the pipeline (`/readyz`) and the
  planner (`/schedule` reachable).
- **Left — send:** the "Plan with Human-aware Task Planning" button; the
  editor (JSON text area holding the last planned or loaded schedule, with a
  syntax indicator — invalid JSON may still be sent on purpose — plus *Send*
  and *Reset*); a collapsed "ideas to break it" hint for the presenter, generated
  from the schedule currently in the editor (e.g. "Drawer 3 holds box B: set
  drawer 3 to `enabled: false`") because the planner may return a different,
  equally valid plan on another run; the preset buttons; a collapsed "Send
  from a terminal" hint with the `kafka-console-producer` command.
- **Right — result:** one large card for the latest message.
  - Waiting: "Sent to `mfg.schedule.output` … waiting for the semantic bus".
  - Published (green): counts — orders, operators, drawers in use,
    replenishments — and up to 5 facts derived from the JSON-LD, e.g.
    "Order 101 → operator 0, box A", "Drawer 3 holds box B",
    "Replenish drawer 1 with A before order 103".
  - Quarantined (red): the stage ("validation" or "mapping"), then one line
    per distinct violation: entity in words ("Drawer 4", "Order 105",
    "Box type A") and the shape's `sh:message`. For a mapping failure, the
    failure reason in one sentence.
  - No result after 15 s: "No result yet — is the pipeline running?"
  - **Technical details** (collapsed): JSON-LD, `ai4work.*` headers,
    validation report (Turtle), source topic/partition/offset.
- **Bottom — timeline:** one row per message on the source topic (time,
  origin — *demo* or *external* — outcome, click to show it in the card); an
  external message also takes over the result card when it arrives and counters: sent, published, quarantined.

Text in English.

## Components

All in namespace `sembus` on the Docker Desktop cluster, next to the existing
Kafka and pipeline. New folder `demo/`.

| Unit | What it does | Depends on |
|---|---|---|
| `htp-planner` Deployment + Service | FBK's scheduler image, built from `manufacturing-scheduler` at `f8b638d` (`fbk-scheduler:f8b638d`), port 5000 | — |
| `sembus-demo` Deployment + Service | Python 3.12, FastAPI, `confluent-kafka`, `rdflib`; serves the page and the API below | Kafka, planner, pipeline admin port |
| `demo/static/index.html` | the whole UI: plain HTML/CSS/JS, no build step, no external CDN (works offline) | the API |

### API (`sembus-demo`)

| Endpoint | Behaviour |
|---|---|
| `GET /api/presets` | names and payloads of the presets and of the small planning instance |
| `POST /api/plan` | calls `POST http://htp-planner:5000/schedule?time_limit=10` with the small instance; on 200, sends the solution; returns `{id, partition, offset, payload}`. On error: 502 with the planner's message |
| `POST /api/send` | body = raw bytes to send (any text, valid JSON or not); returns `{id, partition, offset}` |
| `GET /api/events` | Server-Sent Events: `input` when a message appears on the source topic (`{partition, offset, origin: demo|external, payload}`), then `outcome` when its result arrives (`{partition, offset, outcome: published|quarantined, stage, summary/violations, details}`) |
| `GET /api/status` | pipeline `/readyz` and planner reachability |

### Matching a message to its outcome

Every message is identified by its `(partition, offset)` on
`mfg.schedule.output`. A consumer (own group id, starts at the latest offset)
reads the source topic and both output topics. Source records become `input`
events; the ones the service sent itself (known from the producer's delivery
report) are labelled *demo*, everything else *external*. The pipeline stamps
every output with `ai4work.source.partition` / `ai4work.source.offset`
headers, and the dead-letter envelope carries `source.partition/offset`, so
each output is joined to its input. The demo only reads the source topic; it
never writes to it except when the presenter sends.

### Turning outputs into plain language

- **Published:** parse the compact JSON-LD (it uses the `d:`, `msws:`, `sws:`
  prefixes of `ai4work.context.jsonld`), count nodes by type, and build the
  facts from `msws:FillingTask` / `sws:assignedTo`, `msws:Drawer` /
  `msws:holdsBoxType`, `msws:ReplenishTask`.
- **Quarantined at validation:** parse `validationReport` (Turtle) with
  rdflib; for each `sh:result` take `sh:focusNode` and `sh:resultMessage`;
  render the focus IRI as words (`d:drawer/4` → "Drawer 4",
  `d:fillingtask/105` → "Order 105", `d:boxtype/A` → "Box type A",
  `d:replenishtask/17/drawer-1` → "Replenishment of drawer 1 at order 17");
  deduplicate (identical entity + message — `sh:equals` reports twice).
- **Quarantined at mapping:** `failureReason`, first sentence.

## The small planning instance

Checked with the planner on 2026-10-06: 10 orders (ids 101–110, boxes A/B/C),
2 operators, drawers 1 (L), 2 (M), 3 (M) enabled and 4 (S) disabled,
capacity 4 per drawer, a replenishment can start every 2 constructions. The
planner returns an optimal plan in about 0.2 s with `time_limit` set
(without one it ran 29 s — always pass `time_limit`): drawer 1 → A,
2 → C, 3 → B, two replenishments, about 2 KB of JSON. FBK's own validator
reports it feasible, and it conforms to shapes 0.4.0. Its solution is also
stored as the *Pre-planned schedule* preset.

### Time limit

The planner is always called with `time_limit=10`. The instance is solved to
proven optimality in about 0.2 s, so the limit does not change the result; it
bounds the wait if the planner is slow. The planner may still return a
different equally valid plan between runs, which is why the "ideas to break
it" hint is generated from the current schedule. (For the pilot, a short
limit on large instances can yield non-optimal plans or none; the bus cannot
show `is_solution_optimal` yet — F7, Q16.)

## Error handling

- Planner down or slow (> 15 s): card says "Planning failed: …"; the
  *Pre-planned schedule* preset is the fallback.
- Kafka unreachable: `/api/send` returns 503; card says so.
- No outcome within 15 s: "No result yet"; a late outcome still updates the
  card and timeline.
- Browser reconnects: the SSE stream re-sends the last 20 outcomes.

## Deployment and access

`demo/k8s.yaml` (both Deployments and Services) and `demo/Dockerfile`;
images built locally, `imagePullPolicy: Never`, as in `deploy/local/`.
Access: `kubectl --context docker-desktop -n sembus port-forward svc/sembus-demo 8088:80`,
then <http://localhost:8088>. `demo/README.md` has build, deploy, the
pre-demo check and the 2-minute script.

## Testing

- Unit tests (pytest) for the pure parts: IRI → words, report → violations
  (deduplicated), JSON-LD → summary, against fixtures produced by the real
  pipeline (`invalid-schedule`, `infeasible-drawers`, the planned schedule).
- `demo/smoke.sh`: against the deployed demo — plan, send each preset,
  check each expected outcome arrives on `/api/events` within 15 s; and one
  message sent with `kafka-console-producer` inside the Kafka pod must show up
  as *external* with its outcome.
- A run-through of the 3-step story in the browser before handing over.

## Out of scope

Graph visualisation, one-click defects, oversized schedules, authentication, ingress, running anywhere but the
local cluster, GitLab CI for `demo/`.
