# Runbook: investigating and replaying a dead-lettered message

Ownership of this loop is Q9 (spec §8.3) — assign before pilot use.

## 1. Find the record

Every dead-letter record carries the same provenance headers as a semantic
record, plus two more (spec §4.3):

| Header | Meaning |
|---|---|
| `ai4work.failure.stage` | `mapping` or `validation` |
| `ai4work.failure.reason` | Short summary (first ~3 SHACL messages, or the mapping exception) |
| `ai4work.source.topic` / `.partition` / `.offset` | Exact original record |

Inspect the topic directly, or through the Kafka inspector of the
administration and inspection environment (spec §8.4, D4.8 §2.2.1).

## 2. Read the envelope

The record value is a JSON envelope (`eu.ai4work.semantic.model.DeadLetterEnvelope`):

- `originalPayload` — the source record, verbatim (parsed back to JSON if it
  was valid UTF-8/JSON; base64 otherwise).
- `mappedJsonLd` — present if mapping succeeded; the graph that failed
  validation.
- `failureStage`, `failureReason` — where and (briefly) why.
- `validationReport` (Turtle) — present for validation failures: the full
  SHACL report, with `sh:focusNode`, `sh:resultPath` and `sh:resultMessage`
  naming exactly what failed and on which individual.

## 3. Decide what needs fixing

- **`failureStage: mapping`** — usually a payload the mapping did not expect
  (malformed JSON, an unexpected shape). Check the producer.
- **`failureStage: validation`** — either the payload violates a real
  constraint (fix the producer) or the shape is wrong/too strict for a
  legitimate payload (fix `artefacts/shapes/...`, see Q4 for shape
  ownership).

## 4. Replay

Once the payload or the mapping/shapes are fixed:

- **Payload fix:** the producer re-publishes the corrected record to the
  **original source topic** (e.g. `mfg.schedule.output`). The pipeline
  processes it exactly like any other message — no special replay path
  exists or is needed, because mapping is deterministic and IRIs are
  content-derived (spec §8.3): there is no risk of creating a duplicate
  individual alongside the failed attempt.
- **Mapping/shapes fix:** bump `artefacts/manifest.yaml`, redeploy (S10 — no
  hot reload), then have the producer (or an operator, by re-consuming the
  dead-letter record's `originalPayload` and republishing it) resend the
  affected record(s) to the source topic.

Do not republish to the semantic or dead-letter topics directly — they are
pipeline output, not input (S14 keeps the pipeline from feeding itself).
