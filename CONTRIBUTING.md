<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Contributing

This is a two-partner repository (TTS, UNP — spec SEM-01 §5.1) implementing
a shared piece of AI4Work infrastructure. This document is how to contribute
to it safely, regardless of which side of the ontology/pipeline line your
change falls on.

Read [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) first if you haven't —
it's short, and it'll save you from re-deriving the layering. If your change
is a SHACL shape or a mapping, read [docs/semantic-validations.md](docs/semantic-validations.md)
or [GUIDE.md §3](docs/GUIDE.md#3-extending-it) instead of this file's Java
conventions section.

## Who owns what (spec §5.1, Q10)

| Area | Lead | Notes |
|---|---|---|
| `artefacts/ontologies/` | TTS | Currently a placeholder — see [docs/findings.md](docs/findings.md) F3 |
| `artefacts/shapes/` | TTS | Co-reviewed (Q4) |
| `artefacts/mappings/` | Co-authored | Needs both ontology knowledge and familiarity with the producer's payload |
| `artefacts/routing.yaml`, `pipeline/` | UNP | The application code and its configuration |
| Everything else (docs, CI, Helm) | Whoever's making the change | No fixed owner |

This is a norm, not an enforced permission boundary — the repository has no
`CODEOWNERS` file yet. If you're TTS opening a PR that touches
`pipeline/src/main/java`, or UNP opening one that adds an ontology property,
say so explicitly in the PR description and ask for review from the other
side.

## Environment

Everything builds and tests in Docker — you do not need a local JDK or
Maven. See [GUIDE.md §1.3](docs/GUIDE.md#13-building-without-running) for the
exact commands. If you do have a local JDK, it must be **21**; check with
`java -version` before assuming a local `mvn test` will work — the Kafka
Streams 4.3.0 / Jena 5.6.0 stack needs it.

## Before opening a PR

1. **Tests pass:**
   ```bash
   docker run --rm -v "$PWD":/repo -w /repo/pipeline maven:3.9-eclipse-temurin-21 mvn -B test
   ```
2. **If you touched a `.yarrrml.yml`, the compiled RML is not stale** — CI
   fails this exact check, so catch it locally first:
   ```bash
   ./tools/compile-mappings.sh --check
   ```
   If it fails, run `./tools/compile-mappings.sh` (no `--check`) and commit
   the regenerated `.rml.ttl` alongside your `.yarrrml.yml` edit — never
   commit one without the other.
3. **If you touched `artefacts/mappings/` or `artefacts/shapes/` for the
   manufacturing route, consider re-running the benchmark** —
   [docs/benchmarks/](docs/benchmarks/) exists to catch throughput
   regressions before they reach production, not after:
   ```bash
   ./tools/run-benchmark.sh --warmup=2000 --iterations=10000
   ```
   You don't need to add a new report for every change — do add one (see the
   existing reports for the format) if you changed something that plausibly
   affects performance (a new SPARQL-based shape constraint, a much larger
   mapped graph, a new serialization step).
4. **Keep the artefact set consistent.** Every class or property in a
   vocabulary namespace that a mapping or shape uses must be declared in
   `artefacts/ontologies/`, and every ontology's `owl:versionInfo` must equal
   `manifest.yaml`'s `ontologyVersion` — the pipeline refuses to start
   otherwise (`ArtefactConsistencyTest` catches it in `mvn test`).
   If your change alters what the manufacturing mapping produces, update the
   reviewed golden graph `artefacts/tests/manufacturing/valid-schedule.expected.ttl`
   deliberately and say why in the PR.
5. **Bump `artefacts/manifest.yaml`** if you changed anything under
   `artefacts/ontologies/`, `mappings/`, or `shapes/` — this is what travels
   in the `ai4work.*.version` headers (S11) and what a rollback pins to
   (S10). A PR that changes an artefact without bumping its version number
   in the manifest will be asked to fix that before merge.
6. **Add a fixture, not just an assertion**, for mapping/shape changes — a
   sample payload under `artefacts/tests/<domain>/` that exercises the new
   behavior, alongside the test. See `ManufacturingCaseTest` for the
   pattern: one payload that should conform, one that shouldn't and names
   the specific constraint that fails it.
7. **Changed runtime behaviour** (topology, processor, headers, envelope,
   startup checks, Kafka configuration)? Run the end-to-end suite against a
   real broker and attach the `summary.md` to the PR:
   ```bash
   ./e2e/run-e2e.sh
   ```
   A new behaviour gets a new scenario (see
   [docs/testing/E2E-TEST-PLAN.md §10](docs/testing/E2E-TEST-PLAN.md#10-extending-the-suite))
   and a row in [docs/spec-conformance.md](docs/spec-conformance.md).
8. **New Kubernetes-facing config?** Re-render the Helm chart and check it
   both with and without the new value set:
   ```bash
   docker run --rm -v "$PWD/deploy/helm/semantic-bus":/chart alpine/helm:3.16.2 lint /chart
   docker run --rm -v "$PWD/deploy/helm/semantic-bus":/chart alpine/helm:3.16.2 template test /chart
   ```

## Code conventions (Java)

- **Java 21**, records over classes wherever the type is just data
  (`Route`, `ValidationOutcome`, `ProcessedRecord`, …) — this is the
  prevailing style throughout `pipeline/src/main`, not a preference to
  reconsider case by case.
- **No payload-specific knowledge in Java, ever** (S3). If a change adds an
  `if` branching on a field name, a class name, or a topic name beyond
  routing dispatch, it almost certainly belongs in a mapping or shape file
  instead — see [GUIDE.md §3.4](docs/GUIDE.md#34-when-you-do-need-to-touch-java)
  for the two situations that are genuine exceptions.
- **Javadoc explains *why*, tied to a spec decision, not *what*.** Look at
  any existing class (`OutputInvariants`, `RoutingRegistry`) for the pattern:
  a one-line summary, then the spec section/decision (`S7`, `§8.3`) that
  explains why the code does this rather than the obvious alternative. A
  javadoc comment that just restates the method signature in prose isn't
  useful here and won't be asked for.
- **Fail loudly, not silently**, especially at startup and at artefact-load
  time (`RoutingRegistry`, `ArtefactManifest` throw `IllegalStateException`
  on anything malformed). A typo in `routing.yaml` should be a deployment
  failure, not a route that's silently never subscribed.
- **Per-record processing must never crash the stream thread.** Anything
  that can fail on a single bad record (mapping, validation, serialization)
  is caught in `SemanticProcessor` and routed to the dead-letter topic (S9)
  — see that class before adding a new failure mode.

## Testing conventions

- Unit/integration tests live under `pipeline/src/test/java`, mirroring the
  `main` package structure.
- Tests that need the real artefacts use
  [`TestArtefacts`](pipeline/src/test/java/eu/ai4work/semantic/support/TestArtefacts.java)
  to resolve `artefacts/` — never a duplicated copy. If you're tempted to
  copy an artefact into `src/test/resources`, don't; point at the real one
  instead, the same way `ManufacturingCaseTest` and `RoutingRegistryTest` do.
- `SemanticTopologyBuilderTest` uses `TopologyTestDriver` to exercise the
  *real* wired topology end to end (no mocking of Kafka) — prefer extending
  that pattern over adding narrower mocks when testing a new route.
- End-to-end tests (`pipeline/src/test/java/.../e2e/`, tag `e2e`, `*IT`) need
  a running stack and are excluded from `mvn test`; `e2e/run-e2e.sh` runs
  them with `-Pe2e`. They correlate outputs to inputs through the provenance
  headers — never by "latest record on the topic".
- The benchmark (`pipeline/src/test/java/.../benchmark/`) is deliberately
  **not** a JUnit test — it has no pass/fail assertion to make (spec §8.1:
  no target exists yet). Don't wire it into `mvn test`; it's a standalone
  tool invoked via `tools/run-benchmark.sh`.

## Commit / PR conventions

- Commit messages: a short imperative summary line, then a body explaining
  *why*, referencing the spec decision/section where relevant (`S7`, `§4.3`,
  `Q9`) — reviewers who know the spec but not your change should be able to
  place it from the message alone.
- If your change resolves or narrows one of the spec's open questions
  (§12), say which one in the PR description, even if it's not fully
  closed.
- If your change is a deliberate deviation from something the spec states,
  say so explicitly and why — don't let it look like an oversight for the
  next person to "fix" back to spec-literal behavior.

## Reporting a gap without fixing it

Found something wrong or missing but don't have time to fix it? Add it to
[docs/findings.md](docs/findings.md) rather than leaving it undocumented —
that file exists specifically to track exactly this (see F1–F4 for the
format: status, consequence, options, what's actually needed).
