<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# ADR 0002: Route-independent output contract and deploy-time artefact consistency

**Status:** Accepted, 2026-09-23 (spec-conformance review, findings R4–R6).

## Context

Two guarantees in SEM-01 were not enforced by anything:

- §4.3 promises that the semantic topic carries "typed nodes each carrying an
  `@id`", and S8 that individuals and vocabulary live in separate
  namespaces. SHACL shapes only see the nodes they target
  (`sh:targetClass`), so an untyped node — in practice a reference to an
  entity the event does not describe — passed validation and was published.
  A real manufacturing payload (a replenishment for an order absent from the
  schedule) did exactly that.
- S13 says ontologies are "loaded by the pipeline at deployment", and
  Annex A that mapping property names "must be verified against the current
  msws.ttl". The pipeline never loaded the ontologies; a renamed or
  misspelt term would have produced a graph no shape targets, and conformed.

## Decision

1. **Output contract** (`OutputContract`), checked on every record next to
   the route's shapes, results merged into the same SHACL report: every
   node typed; every subject in the instance namespace; every predicate and
   class in a vocabulary namespace. The namespaces are pinned in
   `manifest.yaml`. It is not configurable per route: it is part of the
   message contract consumers rely on.
2. **Deploy-time consistency** (`ArtefactConsistency`), before the topology
   is built: every ontology's `owl:versionInfo` equals
   `manifest.ontologyVersion`, and every vocabulary-namespace term used by an
   enabled route's mapping or shapes is declared in the ontologies. Any
   failure stops the process with the complete list.
3. Ontologies stay **off the hot path** (S4): they are read once, at startup,
   for the consistency check only.

## Consequences

- Validation cost per single-order event roughly doubled (≈0.025 → ≈0.048 ms
  p50), still ~2.5% of end-to-end cost (benchmarks, 2026-09-23 correction).
- Replacing the placeholder ontologies with the TTS deliverable (F3) becomes
  a mechanical check: the pipeline lists every term the real ontology lacks.
- Adding a property to a shape now requires declaring it in the ontology
  first — intended friction.
- The contract component IRIs (`https://ontology.ai4work.eu/shapes/contract#…`)
  appear in dead-letter reports and are documented in the runbook.
