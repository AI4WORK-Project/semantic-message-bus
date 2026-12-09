<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Open questions — decision register and plan

Status of every open question in SEM-01 §12 (Q1–Q17), plus the questions the
implementation, D4.8 §2.2.4 and FBK's real scheduler contract have raised
since (Q-N1…Q-N7). Each entry has the default the code ships today, a
proposed answer, and who has to decide it.

**The approach:** none of these block the code any more. Every question has
a working, configurable default, so a decision changes an artefact or a value,
not the design. What is left are decisions only their owners can make. They
are grouped into **four asks**, one per owner, so each owner gets one message
instead of seventeen.

Last reviewed: 2026-09-29 (D4.8 v1.0 §2.2.4; FBK manufacturing-scheduler `f8495e9`; pin bumped to `f8b638d` 2026-10-06).

Legend: ✅ closed · 🟢 default in place, confirmation only · 🟡 partly answered · 🔴 open, needs a decision · ⚠️ conflicting sources

## Summary

| # | Question | Status | Owner | Needed by |
|---|---|---|---|---|
| Q1 | Namespace base URIs | 🔴 | TTS | before the first real message is published |
| Q2 | v1 source topics | 🟡 | FBK + UNP | first real message |
| Q3 | Semantic topic granularity | ⚠️ | WP4 architecture (UNP/TTS) | pilot |
| Q4 | Shapes authorship and v1 coverage | 🟡 | TTS (author), UNP (review) | pilot |
| Q5 | Header conventions | 🟢 | WP4 | pilot |
| Q6 | Throughput / latency targets | 🔴 | Pilot owner (manufacturing) | pilot sizing |
| Q7 | Retention | ✅ implemented (2026-12-07) | Cluster operator | — |
| Q8 | ACLs | 🟡 SCRAM + ACLs implemented; Keycloak open | Cluster operator + security (Keycloak) | shared-cluster deploy |
| Q9 | Dead-letter replay ownership | 🔴 | Pilot owner + FBK + TTS | pilot |
| Q10 | Repository and CI | ✅ (D4.8) | UNP/TTS | — |
| Q11 | Deployment sizing | 🟡 planned: 3 × 500m (see Ask 4) | Cluster operator | shared-cluster deploy |
| Q12 | Avro / schema registry in use? | 🟡 | Producer teams | before any Avro work |
| Q13 | Knowledge-graph trigger | 🔴 (tier 3) | Pilots | later |
| Q14 | Binary RDF (Jelly) | 🟡 (tier 3) | UNP | after F5 profiling |
| Q15 | Further domains | 🟡 (tier 3) | FBK + WP4 | later |
| Q16 | `msws:ScheduleQuality` | 🔴 | TTS, blocked on Q-N2 | final ontology |
| Q17 | Drawers as individuals | 🟢 implemented, terms PROPOSED | TTS | final ontology |
| Q-N1 | Who publishes the scheduler's output to Kafka | 🔴 | FBK + pilot integrator | first real message |
| Q-N2 | Schedule identifier | 🔴 | FBK | first real message |
| Q-N3 | Operator identity | 🔴 | FBK + pilot | pilot |
| Q-N4 | Execution sequence, box forming (`FormingTask`) | 🔴 | FBK | pilot (D4.8 claims it) |
| Q-N5 | Columnar `orders` | 🔴 | FBK | pilot |
| Q-N6 | Spec Annex A and D4.8 alignment with the real contract | 🔴 | SEM-01 / D4.8 editors | D4.8 submission |
| Q-N7 | Push the repository to the D4.8 location | ✅ (2026-12-09) | UNP | — |

## The four asks

### Ask 1 — FBK (scheduler owner): Q-N1, Q-N2, Q-N3, Q-N4, Q-N5, Q2

One request, all backwards-compatible additions to the solution JSON:

1. **Who puts the solution on Kafka, and under which key?** The scheduler is a
   REST service (`POST /schedule`); nothing publishes its response today.
   Proposal: the pilot's orchestrator that calls `/schedule` publishes the
   response body, unchanged, to `mfg.schedule.output`, with the record key
   set to the schedule id (item 2). (Q-N1, Q2)
2. **Add `schedule_id`** (string, unique per run) and `created_at` at the
   root. That gives task IRIs a scope (`d:schedule/{id}/fillingtask/{order}`,
   fixing F7) and gives the solver metadata a subject (Q16). (Q-N2)
3. **Stable operator identity** — an `operator_id` (person or station) next
   to the positional `operator` index. Until then operator IRIs are only
   meaningful within one schedule (F10). (Q-N3)
4. **Explicit positions** — a `position` on each entry of an operator's
   `orders` list, and a keyed form for `box_constructions`. Positions are what
   RML cannot recover. They enable `sws:hasNextTask` (the operator work
   sequence D4.8 promises) and `msws:FormingTask`. (Q-N4, F9)
5. **Row-form orders** — `order_details: [{order, date, item, height,
   width, depth, box}]` alongside the columnar `orders`. That gives dates and
   dimensions to the ontology. (Q-N5, F9)

Every addition is optional for the pipeline. Today's mapping keeps working,
and each item unlocks one more mapped field (a mapping and golden-file
change). `tools/check-fbk-contract.sh` reports when FBK's `main` moves past
the pinned commit.

### Ask 2 — TTS (ontology owner): Q1, Q4, Q16, Q17, F3

1. **Q1 — base URIs.** Placeholders `https://ontology.ai4work.eu/{msws,sws}#`
   (vocabulary) and `https://data.ai4work.eu/` (instances). They live only in
   `artefacts/manifest.yaml` and the mappings, and are enforced on every
   record (S8). Changing them before the first real message costs nothing;
   after it, every minted IRI changes. **Needed first.**
2. **Q17 / F8 — confirm or rename the PROPOSED terms** in `msws.ttl`:
   `Drawer`, `hasBoxSize`, `hasDrawerSize`, `hasDrawerLevel`, `isEnabled`,
   `holdsBoxType`, `replenishesDrawer`. They are what the real contract needs
   and D4.2 does not name.
3. **Q16 — a class for solver metadata** (`msws:ScheduleQuality` or a
   property set on the schedule), once Q-N2 gives the schedule an IRI.
4. **Q4 — shapes authorship.** D4.8 confirms the scope (counts, datatypes,
   value ranges, class membership — what `fbk-solution.shapes.ttl` checks).
   Proposal: TTS authors, UNP reviews, CODEOWNERS enforces it once the
   repository is pushed (Q-N7).
5. **F3 — deliver the real `msws.ttl` / `sws.ttl`.** `ArtefactConsistency`
   then lists every term the mappings use that the ontology does not declare,
   so the swap is one test run.

### Ask 3 — WP4 architecture / D4.8 editors: Q3, Q5, Q-N6

1. **Q3 — one semantic topic per source topic, or one shared
   `semantic-events`?** The spec proposes per-source; D4.8 Figure 5 shows a
   shared topic. The code supports both: `semanticTopic` in `routing.yaml`
   is per route, so a shared topic is several routes naming the same one.
   **Recommendation: per source topic.** Consumers subscribe by pattern
   (`.*\.semantic`) or by name, and retention and ACLs can differ per domain
   (Q7, Q8). A shared topic makes every consumer read and discard every
   domain. The D4.8 revision carries a comment asking for this decision.
2. **Q5 — headers.** Implemented exactly as §4.3 proposes (`ai4work.route.id`,
   `.ontology.version`, `.mapping.version`, `.shapes.version`,
   `.pipeline.version`, `.source.topic/partition/offset`, plus
   `.failure.stage/reason` on dead letters), producer headers passed through,
   inherited `ai4work.*` headers never trusted (E2E-07). Proposal: confirm
   as-is.
3. **Q-N6 — Annex A and D4.8 describe a payload the scheduler does not emit**
   (F8). Proposal: Annex A references FBK's `instance_solution_schema.json`
   instead of restating a payload. D4.8 §2.2.4 drops the `FormingTask` and
   "operator work sequence" claims until Ask 1 items 3–4 land (the tracked
   revision has comments on both).

### Ask 4 — cluster operator, security and pilot owner: Q6, Q7, Q8, Q9, Q11, Q12

1. **Q7 — retention.** Default in the compose files and PRODUCTION.md:
   source and semantic topics 7 days, dead-letter 30 days (it is acted on by
   hand, and an envelope may point back at the source offset when the original
   was too large to embed — F11). Proposal: accept, with the dead-letter
   retention ≥ the replay SLA from Q9.
   **Implemented (2026-12-07):**
   - `mfg.schedule.output.semantic` keeps 7 days and `semantic.dead-letter` 30 days.
   - `mfg.schedule.output` uses the broker default of 168 h (7 days).
   - The link to the Q9 replay SLA is still to be confirmed.
2. **Q8 — ACLs.** D4.8: role-based via Keycloak per user or service.
   Proposal: a semantic topic inherits its source topic's read ACL (it
   carries the same information). The pipeline's service identity may read
   sources and write semantic and dead-letter topics, nothing else. The
   dead-letter topic is readable only by the replay owners (Q9), because it
   holds raw payloads. SASL/SCRAM configuration is supported
   (`KafkaClientProperties`, PRODUCTION.md §2).
   **Implemented (2026-12-07), as an interim:** the
   shared Kafka requires SCRAM-SHA-512, with Strimzi's simple authorizer.
   Service identity `semantic-bus` has exactly the rights proposed above:
   - Read on the source topic;
   - Write on the semantic and dead-letter topics;
   - Describe on the three topics;
   - its own consumer groups.

   Keycloak (D4.8) remains open: Strimzi can switch
   listeners to OAuth later without changing the ACL model.

   One planned exception needs a decision: the demo console's user
   (`sembus-demo`) would read `semantic.dead-letter`
   in order to show why a message was quarantined. That goes against the
   "replay owners only" rule above. Options:
   - accept it for the demo, since it only ever sends demo payloads;
   - give the demo a separate dead-letter topic;
   - show only the failure reason from headers.
3. **Q9 — replay ownership.** Proposal: the pilot integrator watches
   `SemanticBusDeadLetterRatioHigh`. FBK fixes payload defects (mapping-stage
   failures, usually a contract change); TTS/UNP fix mapping and shape defects;
   the integrator re-publishes (runbook `runbooks/dead-letter-replay.md`).
4. **Q6 / Q11 — targets and sizing.** One schedule is one message, and a
   500-order schedule takes about 260 ms end to end on a laptop (benchmark
   [2026-09-29](benchmarks/P2-fbk-contract-2026-09-29.md)), so throughput is unlikely to be the constraint. Latency per
   schedule and message size are. Proposal: target p99 < 2 s per schedule
   (the default alert threshold); 1 replica, 1 thread per route until a
   second domain arrives; requests 1 CPU / 1 GiB. The namespace is the shared
   integration namespace (D4.8 §3.3).
   **Planned (2026-12-08):**
   - Kafka and the bus get separate namespaces, rather than one shared integration namespace.
   - 3 replicas, one per partition of the source topic, each requesting 500m CPU and 1 GiB. This deviates from the 1-replica proposal for availability.
   - The lower CPU request leaves room for the demo console and the planner.
   - Q6's latency target is still open.
5. **Q12 — Avro.** D4.8 §3.1 standardises on JSON; FBK emits JSON. Proposal:
   close as "no Avro in v1" unless a producer objects. That removes the
   Schema Registry work package (−2–3 pw).

## Tier 3 (no action now)

- **Q13 — knowledge graph.** The first concrete trigger would be the D4.8
  "operator work sequence across days" query, which also needs Q-N2 and Q-N4.
- **Q14 — Jelly.** F5 shows JSON-LD serialization dominates (≈ 90 % of
  per-schedule time at 500 orders). Profile and optimise `JsonLdSerializer` first; Jelly is
  the fallback.
- **Q15 — further domains.** FBK's logistics and healthcare scheduler
  repositories are public. Apply the same pattern: map the published schema
  and add a contract-check job before writing shapes.

## Closed or superseded

- **Q10** — D4.8 Table 1: `github.com/AI4WORK-Project/semantic-message-bus`,
  UNP/TTS; GitHub Actions CI (§3.2).
- **Q-N7** — done 2026-12-09: `main` pushed to
  `github.com/AI4WORK-Project/semantic-message-bus`, replacing the repository's
  placeholder README commit. GitLab (`origin`) stays the working remote; push
  both. GitHub Actions CI (D4.8 §3.2) and CODEOWNERS (Q4) are not set up there yet.
- **F1** — resolved by the real contract's array form (findings F1).
- **F2** — moot, the real contract has no root date (findings F2).
