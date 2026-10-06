<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# ADR 0001: RML/CARML + SHACL/Jena + JSON-LD as the mapping/validation stack

**Status:** Accepted (reflects spec SEM-01 decisions S3, S4, S6, consolidated here for the implementation).

## Context

The spec's decisions log settles the architecture (Kafka Streams semantic
pipeline, S2) and the two most consequential technology choices: declarative
RML mappings instead of the original proposal's heuristic mapper (S3), and
SHACL validation with reasoning moved off the streaming path (S4). This ADR
records the concrete libraries chosen to implement those decisions and why,
since the spec names the *language* (RML, SHACL) and *format* (JSON-LD) but
the engine choice was left to implementation (spec §6 names CARML and Jena as
the intended engines; this ADR is the record of following through on that).

## Decision

- **Mapping engine:** [CARML](https://github.com/carml/carml) (`io.carml`),
  an embeddable RML engine, executing mappings authored in YARRRML and
  compiled to RML Turtle by the reference `@rmlio/yarrrml-parser`.
- **Validation engine:** Apache Jena's `jena-shacl` module.
- **RDF library boundary:** CARML builds on RDF4J; validation and JSON-LD
  serialization use Jena. The two cross once per record, via CARML's own
  `carml-converters-jena` bridge (statement-by-statement, in memory) — not a
  serialize/reparse round trip through an intermediate RDF syntax.
- **JSON-LD serialization:** [Titanium JSON-LD](https://github.com/filip26/titanium-json-ld),
  compacted against a fixed project `@context`, with a canonical key/array
  ordering applied on top (not part of the JSON-LD spec) so that reprocessing
  a record is byte-identical (spec §8.3).

## Consequences

- Two RDF stacks (RDF4J + Jena) are both on the classpath. Their Jena-family
  dependencies must be version-pinned together (a BOM import in the Maven
  build) — CARML's `carml-converters-jena` module is built against an older
  Jena than `jena-shacl` needs, and mixing versions fails at class-init time
  with a `NoSuchMethodError`, not a compile error.
- Onboarding a new mapping language feature is bounded by what CARML/RML
  supports; the manufacturing case's `operator_order_lists` gap
  ([docs/findings.md](../findings.md) F1) is a concrete instance of this
  boundary (JSONPath cannot iterate a JSON object's own keys).
- The pipeline has no dependency on RMLStreamer (the scale-out fallback named
  in spec §6); CARML alone is expected to be sufficient at pilot volumes,
  to be confirmed by the P2 benchmark (spec §8.1, Q6).
