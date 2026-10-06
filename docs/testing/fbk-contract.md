<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# FBK contract check

Checks that the manufacturing route maps what FBK's scheduler **really**
emits, not a description of it. The route was first written against the
payload in SEM-01 Annex A, which the scheduler does not produce; the old
mapping would have dead-lettered every real message
([findings.md](../findings.md) F8). This check exists so that cannot happen
again silently.

| | |
|---|---|
| Script | [`tools/check-fbk-contract.sh`](../../tools/check-fbk-contract.sh) (+ [`tools/fbk_schema_check.py`](../../tools/fbk_schema_check.py)) |
| Test | [`FbkUpstreamContractTest`](../../pipeline/src/test/java/eu/ai4work/semantic/mapping/FbkUpstreamContractTest.java) |
| CI | job `fbk-contract` in [`.github/workflows/ci.yml`](../../.github/workflows/ci.yml); output goes to the job summary |
| Upstream | `github.com/AI4WORK-Project/manufacturing-scheduler` |
| Pinned commit | `f8b638dd08f095ed1eccbe6cc3e93e2b6e55f8e6` (was `f8495e9` until 2026-10-06) |
| Route artefacts | [`fbk-solution.yarrrml.yml`](../../artefacts/mappings/msws/fbk-solution.yarrrml.yml), [`fbk-solution.shapes.ttl`](../../artefacts/shapes/msws/fbk-solution.shapes.ttl), fixtures under [`artefacts/tests/manufacturing/`](../../artefacts/tests/manufacturing/) |

---

## 1. What it checks

The script clones FBK's repository at the pinned commit (or uses a local
checkout) and runs three steps.

1. **Fixtures against FBK's JSON Schema.** Every `*.json` under
   `artefacts/tests/manufacturing/` is validated against
   `examples/instances/instance_solution_schema.json` (JSON Schema
   draft-07, `jsonschema` 4.23.0, in a `python:3.12-alpine` container). The
   fixtures include the deliberately non-conformant ones:
   `invalid-schedule.json` and `dangling-replenishment.json` are
   schema-valid, and fail only on rules that need the graph (see
   [semantic-validations.md](../semantic-validations.md#what-the-non-conformant-fixtures-produce)).
   A fixture with a field the scheduler does not emit fails here.
2. **FBK's own example output through mapping and shapes.**
   `FbkUpstreamContractTest` (run with `-Dfbk.dir=<checkout>`) takes every
   `*solution*.json` under `examples/` — except the schema and annotated
   copies, which are not wire format — maps it with the compiled
   `fbk-solution.rml.ttl`, checks there are no blank nodes, validates it with
   `fbk-solution.shapes.ttl` (must conform), and asserts that nothing was
   dropped: one `msws:FillingTask` and one `sws:assignedTo` per order in
   `operator_order_lists`, one `msws:FillOperator` per list entry, one
   `msws:ReplenishTask` per replenishment, one `msws:Drawer` per drawer on
   either level. It prints input size, triples, orders and compact JSON-LD
   size per example.
3. **Upstream drift.** The pinned commit is compared with upstream `HEAD`.
   A moved `HEAD` is **reported, not failed** — FBK may commit things
   unrelated to the output — so someone reviews it and bumps the pin (§4).

Without `-Dfbk.dir`, `FbkUpstreamContractTest` is skipped, not failed, so
`mvn test` does not need network access.

## 2. Running it

```bash
tools/check-fbk-contract.sh                          # clone at the pinned commit
FBK_DIR=../manufacturing-scheduler tools/check-fbk-contract.sh   # use an existing checkout
FBK_REF=<commit> tools/check-fbk-contract.sh         # try a different commit
FBK_SOLUTIONS=<dir> tools/check-fbk-contract.sh      # also check real solver output (below)
```

`FBK_SOLUTIONS` points at a directory of `*.json` responses of FBK's
`POST /schedule`. Each is validated against FBK's JSON Schema (step 1b) and
run through mapping and shapes by `FbkUpstreamContractTest`
(`-Dfbk.solutions`), with the same entity-count assertions. To produce them:

```bash
cd <FBK checkout> && docker build -t fbk-scheduler .
docker run -d --name fbk-sched -p 15000:5000 fbk-scheduler
mkdir ../solutions
for f in tests/instances/*.json; do   # instance_not_solvable.json returns 400: skip it
  curl -s --fail -X POST --json @"$f" "http://localhost:15000/schedule?time_limit=60" \
    -o ../solutions/"$(basename "$f" .json)".solution.json || true
done; docker rm -f fbk-sched
```

Needs Docker, and network access unless `FBK_DIR` is set (step 3 then just
reports "upstream not reachable"). It reuses the `sembus-m2` Maven volume.
The last line is `FBK contract check passed`; any failing step exits
non-zero. The surefire report is left at
`pipeline/target/surefire-reports/TEST-eu.ai4work.semantic.mapping.FbkUpstreamContractTest.xml`.

## 3. Last result

At the pinned commit `f8b638d`, 2026-10-06 (FBK's solver with the `enumerate`
strategy and replenishment granularity, run through its own server):

| Step | Result |
|---|---|
| 1 | All 4 fixtures valid |
| 1b | All 8 solver outputs valid: `tests/instances/instance0`–`3` and `large_8drawers_1/2`, `large_9drawers_1/2`. `instance_not_solvable.json` correctly returns HTTP 400 `{"message":"No solution has been found for the given problem"}` — an error body, not a solution, so it never reaches the route |
| 2 | `instance_solution.json` and all 8 solver outputs map and **conform**, also to shapes 0.4.0 (FBK's validator rules) |
| — | FBK's own `manufacturing/validator.py` reports all 8 solver outputs feasible |

| Input | Bytes in | Orders | Triples | Compact JSON-LD |
|---|---|---|---|---|
| `instance_solution.json` (FBK example) | 123,977 | 500 | 3,593 | 155,573 |
| `instance0` | 23,646 | 300 | 2,187 | 94,380 |
| `instance3` | 46,171 | 600 | 4,341 | 188,457 |
| `large_8drawers_1` | 303,741 | 4,000 | 28,756 | 1,259,864 |
| `large_9drawers_2` | 304,391 | 4,000 | 28,835 | 1,263,536 |

Output keys did not change between `f8495e9` and `f8b638d`, so the mapping,
shapes and fixtures are unchanged; only the pin moved. **The four `large_*`
outputs are 1.26 MB of compact JSON-LD, above the default
`SEMBUS_MAX_RECORD_BYTES` (1,000,000): the pipeline would dead-letter them at
stage `mapping`** ([findings.md](../findings.md) F11). That is the guardrail
working, but real scheduler output of this size needs a decision (raise the
limit and the broker's `message.max.bytes`, or split) before pilot use.

The 156 KB of compact JSON-LD for 500 orders is why the pipeline has a record
size guardrail (`SEMBUS_MAX_RECORD_BYTES`, [findings.md](../findings.md) F11).

## 4. Bumping the pin

When step 3 reports a new upstream `HEAD`:

1. Review the diff between the pinned commit and the new one for
   `examples/instances/` (the schema and example outputs) and for the code
   that builds the solution output under `manufacturing/`.
2. Re-run with `FBK_REF=<new commit>`. If it passes and nothing in the output
   changed, update `FBK_REF` in `tools/check-fbk-contract.sh`; done.
3. If the output contract changed, update in one change: the fixtures
   (keep them schema-valid), `fbk-solution.yarrrml.yml` (then
   `tools/compile-mappings.sh`), `fbk-solution.shapes.ttl`, the golden
   `valid-schedule.expected.ttl`, and any PROPOSED ontology terms in
   `artefacts/ontologies/msws.ttl`.
4. Bump the versions in `artefacts/manifest.yaml` that the change touched
   (`mappingsVersion`, `shapesVersion`, `ontologyVersion`,
   `artefactsVersion`), and update the pin and §3 of this document.

A field FBK adds that fixes a gap below (for example a `schedule_id` or
row-form orders — [open-questions-plan.md](../open-questions-plan.md) Ask 1)
is a mapping change plus a golden-file change, not a new design.

## 5. What a pass does not mean

A passing check means every real message maps to a conformant graph and no
*mapped* entity is dropped. It does **not** mean every field of the
solution is in the graph. Deliberately not mapped, because RML cannot
recover them or there is nothing to attach them to:

- the columnar `orders` arrays — per-order date, item, height, width, depth;
  zipping parallel arrays needs the index ([findings.md](../findings.md) F9,
  Q-N5);
- the order of each operator's `orders` list (their work sequence) and
  `box_constructions` — position only, no key (F9, Q-N4);
- `solver`, `is_solution_optimal`, `index_of_fragmentation` — no schedule
  identifier to mint a subject for (F7, Q16, Q-N2);
- `drawer_capacities`, `box_filling_durations`,
  `box_constructions_per_replenishment`, `minimum_remaining_boxes` — solver
  inputs echoed in the output, not mapped.

Operator IRIs (`d:operator/0`) are positional indices and schedule-local
(F10). The entity counts in step 2 cover only what the mapping claims to
carry.
