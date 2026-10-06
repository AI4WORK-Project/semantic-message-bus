<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Runbook: investigating and replaying a dead-lettered message

Ownership of this loop is Q9 (spec §8.3) — assign before pilot use. The
whole loop below is exercised automatically by end-to-end scenario E2E-06
([testing/E2E-TEST-PLAN.md](../testing/E2E-TEST-PLAN.md)).

## 1. Find the record

Every dead-letter record carries the same provenance headers as a semantic
record, plus two more (spec §4.3):

| Header | Meaning |
|---|---|
| `ai4work.failure.stage` | `mapping` or `validation` |
| `ai4work.failure.reason` | Short summary (first ~3 violation messages, or the mapping error), truncated to 512 characters |
| `ai4work.source.topic` / `.partition` / `.offset` | Exact original record |
| `ai4work.route.id`, `ai4work.*.version` | Route and artefact versions that rejected it |

The record key is the source record's key. Inspect the topic directly, or
through the Kafka inspector of the administration and inspection
environment (spec §8.4, D4.8 §2.2.1).

## 2. Read the envelope

The record value is a JSON envelope, schema `ai4work.semantic.dead-letter/v2`
(`eu.ai4work.semantic.model.DeadLetterEnvelope`):

| Field | Content |
|---|---|
| `failureStage`, `failureReason` | Where and (briefly) why |
| `source` | `topic`, `partition`, `offset` of the original record |
| `artefacts` | Ontology, mapping, shapes and pipeline versions that rejected it |
| `originalPayload` + `originalPayloadEncoding: "utf-8"` | The source bytes **verbatim**, as a string — never re-parsed or re-formatted |
| `originalPayloadBase64` + `originalPayloadEncoding: "base64"` | Instead of the above, when the bytes are not valid UTF-8 |
| `mappedJsonLd` | Present whenever mapping succeeded (i.e. for every `validation` failure): the document that was rejected |
| `validationReport` (+ `validationReportFormat: text/turtle`) | For shape/contract failures: the full SHACL report — `sh:focusNode`, `sh:resultPath`, `sh:resultMessage`, `sh:sourceConstraintComponent` name exactly what failed on which individual |

**Size-limited envelopes.** An envelope never exceeds `SEMBUS_MAX_RECORD_BYTES`
(the producer would reject it, and the stream task would fail on the same
input forever). When it would, it degrades in this order, and says so:

| Field present | Meaning | What to do |
|---|---|---|
| `mappedJsonLdOmitted` | `mappedJsonLd` was dropped | Re-run the mapping on the original locally (`GUIDE.md` §3) |
| `validationReportTruncated` | Only the head of the report is kept | The first violations are there; re-validate locally for the rest |
| `originalPayloadOmitted`, `originalPayloadEncoding: "omitted"` | The original itself did not fit | Read it from `source.topic` / `source.partition` / `source.offset` (below) **before the source topic's retention expires** |

A `mapping`-stage failure whose reason mentions `SEMBUS_MAX_RECORD_BYTES`
means the message was valid but its JSON-LD was too large to publish: switch
to compact JSON-LD, or raise the limit together with the topics'
`max.message.bytes` (PRODUCTION.md §2a), then replay.

```bash
# the original, when the envelope had to omit it
kcat -C -b "$BOOTSTRAP" -t "$(jq -r .source.topic envelope.json)" \
  -p "$(jq -r .source.partition envelope.json)" -o "$(jq -r .source.offset envelope.json)" -c 1 -e > original.bin
```

**v1 → v2 change:** v1 embedded the original payload as re-parsed JSON. That
was not verbatim — duplicate keys were silently dropped and numbers
re-formatted — so a replay was not byte-exact. Tooling reading
`originalPayload` as an object must now read it as a string.

Results whose `sh:sourceConstraintComponent` is in
`https://ontology.ai4work.eu/shapes/contract#` come from the route-independent
output contract rather than a domain shape: `TypedNodeConstraintComponent`
(a node without a type — usually an identifier in the payload that refers to
something the event does not describe), `InstanceNamespaceConstraintComponent`
or `VocabularyNamespaceConstraintComponent` (a mapping defect, S8).

## 3. Recover the exact original bytes

```bash
# utf-8 envelopes (the usual case) — -j prints the string without a trailing newline
jq -j '.originalPayload' envelope.json > original.bin

# base64 envelopes
jq -r '.originalPayloadBase64' envelope.json | base64 -d > original.bin
```

`DeadLetterEnvelope.originalBytes(JsonNode)` does the same in Java.

## 4. Decide what needs fixing

- **`failureStage: mapping`** — the payload could not be turned into a
  JSON-LD document: malformed JSON, a shape the mapping does not expect, or
  (rarely) a mapping defect such as a blank node. Check the producer first.
- **`failureStage: validation`** — the payload mapped, but the result
  violates a shape or the output contract. Either the payload is wrong
  (fix at the producer) or the shape is too strict for a legitimate payload
  (fix `artefacts/shapes/...` — shapes are TTS-led, Q4).

## 5. Replay

Always re-publish to the **original source topic** (e.g.
`mfg.schedule.output`). There is no special replay path, and none is needed:
mapping is deterministic and IRIs are content-derived (spec §8.3), so a
replayed event converges on the same individuals instead of creating
duplicates.

- **Payload fix:** correct `original.bin` and have the producer (or an
  operator) publish it to the source topic, ideally with the original key.
- **Mapping/shapes fix:** change the artefacts, bump `artefacts/manifest.yaml`,
  redeploy (S10 — no hot reload), then re-publish the unchanged
  `original.bin` to the source topic.

Headers: if you copy the dead-letter record's headers onto the replayed
record, the pipeline drops every inherited `ai4work.*` header and writes its
own — provenance on the resulting semantic record always describes the
replay, never the failed attempt. Other headers (e.g. `traceparent`) pass
through.

Do not publish to the semantic or dead-letter topics directly — they are
pipeline output, not input; the routing registry refuses any route that
consumes them (S14).
