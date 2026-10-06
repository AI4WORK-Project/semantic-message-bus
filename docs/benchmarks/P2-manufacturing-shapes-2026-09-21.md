<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# P2 benchmark — manufacturing mapping and shapes

**Date:** 2026-09-21
**Scope:** spec SEM-01 §8.1 / §10 P2 — *"Profile mapping and validation
throughput with representative volumes"* for the manufacturing route
(`mappings/msws/schedule.yarrrml.yml` + `shapes/msws/schedule.shapes.ttl`).
**Tool:** [`tools/run-benchmark.sh`](../../tools/run-benchmark.sh), running
[`MappingValidationBenchmark`](../../pipeline/src/test/java/eu/ai4work/semantic/benchmark/MappingValidationBenchmark.java).

**What this is not:** a pass/fail result against a target. Spec §8.1 is
explicit that no throughput/latency target exists yet (Q6) — this report
establishes a *baseline* and answers the two questions §8.1 actually asks:
which stage is the bottleneck, and does the "horizontal scaling by
partition" premise (spec §4.1) hold up in practice. The other half of
the P2 exit criterion — multi-instance operation and a rolling upgrade with
no message loss — is covered separately by end-to-end scenario E2E-12
([testing/E2E-TEST-PLAN.md](../testing/E2E-TEST-PLAN.md)). See the
correction at the end of this report for the 10-order row.

## Environment (read this before comparing numbers to anything else)

| | |
|---|---|
| Host | Apple M4 Pro, macOS, Darwin 27.0.0 |
| Docker | Desktop, engine 29.8.0, VM allocated 12 CPUs |
| Container | `maven:3.9-eclipse-temurin-21` (Temurin 21.0.12), same image used for CI |
| JVM flags | none beyond the container defaults — no `-Xmx`/GC tuning applied |
| Kafka | **not involved** — this benchmarks the mapping→validate→serialize call chain in isolation, not the full topology, not real network/broker I/O |

This is a laptop running Docker Desktop, sharing CPU with everything else on
the machine (this very session included) — **not** a dedicated, quiet
benchmarking host. Treat every absolute number here as an order-of-magnitude
baseline for spotting regressions and comparing stages against each other,
not as a production capacity-planning input. Re-running on real target
hardware, ideally under `perf`/JFR, is necessary before sizing a production
deployment (see [Recommendations](#recommendations)).

## Methodology

- Payloads are synthetic but shaped exactly like the real fixture
  (`artefacts/tests/manufacturing/valid-schedule.json` / spec Annex A):
  distinct order id, operator, drawer, box dimensions and date per generated
  event, so every iteration maps to distinct IRIs — no artificial caching or
  repeated-input effects (`BenchmarkPayloadGenerator`).
- 3,000 warmup iterations (discarded) let the JIT compile the hot paths
  before any iteration is measured — mapping/validation/serialization all
  build on RDF4J/Jena/Titanium, all of which do meaningful class-loading and
  JIT-sensitive work on first use.
- Each of the 20,000 measured iterations times three stages independently
  with `System.nanoTime()`: **mapping** (`RmlMappingEngine.map`, includes the
  no-blank-node check), **validation** (`ShapeValidator.validate`), and
  **serialization** (`JsonLdSerializer.serialize`) — plus the end-to-end sum.
- Percentiles are nearest-rank (no interpolation) over the full sample.
- The concurrent runs give **each thread its own engine instances** —
  exactly what the real topology does (one `RouteArtefacts` per stream
  thread; see `SemanticTopologyBuilder`) — not one shared instance under
  lock contention.

## Results — single order per event (the documented case, spec Annex A)

```
stage                              n    mean(ms)  p50(ms)  p95(ms)  p99(ms)  p99.9(ms)  max(ms)
mapping (RML/CARML)             20000     0.154    0.139    0.212    0.325    1.321      1.650
validation (SHACL/Jena)         20000     0.026    0.024    0.037    0.048    0.114      1.155
serialization (JSON-LD)         20000     1.562    1.489    1.978    2.574    3.156      13.209
end-to-end                      20000     1.739    1.674    2.239    2.851    3.538      14.124
Throughput (1 thread): 573–593 records/sec, consistent across 3 runs
```

**Finding 1 — serialization dominates, not SHACL validation.** Every
concern spec §8.1 raises is about SHACL: *"published benchmarks put
non-trivial shape sets in the hundreds-of-milliseconds range... incremental
validation in Jena is still work in progress."* On this route, SHACL
validation (Jena) is the **cheapest** of the three stages — roughly 60× faster
than JSON-LD serialization (Titanium) at p50, and mapping (CARML) is 6×
faster than serialization too. If anything in this pipeline needs
optimizing first, on this evidence it's the JSON-LD compaction/canonical-
ordering step in `JsonLdSerializer`, not the shapes.

Plausible reasons serialization is the expensive stage here: it round-trips
through N-Quads text (`RDFDataMgr.write` to a `StringWriter`, then Titanium's
`fromRdf`/`compact` reparsing that text and expanding the JSON-LD algorithm
over it), and the canonical key/array sort added on top (spec §8.3) does
another full tree walk. None of that is inherent to JSON-LD as a format —
it's specific to how this class does the RDF→JSON-LD conversion.

## Results — 10 orders per event (sensitivity to graph size)

```
stage                              n   mean(ms)  p50(ms)  p95(ms)  p99(ms)  p99.9(ms)  max(ms)
mapping (RML/CARML)             5000     0.941    0.903    1.126    1.966    2.183      2.911
validation (SHACL/Jena)         5000     0.286    0.279    0.344    0.399    1.243      1.580
serialization (JSON-LD)         5000    11.321   11.085   13.520   15.044   17.674     35.542
end-to-end                      5000    12.548   12.312   14.846   16.383   19.086     36.901
Throughput (1 thread): 79.5 records/sec
```

**Finding 2 — all three stages scale roughly linearly with event size**
(≈6–10× cost for 10× the statements), and serialization stays the dominant
cost at every size tested. Spec §8.1 already assumes single-order events are
the norm; if a producer ever batches multiple orders per message, expect
proportionally higher per-message latency, led by serialization.

## Results — concurrency (does horizontal scaling by partition hold up?)

```
threads   aggregate throughput   per-thread throughput   end-to-end p50 (ms)   end-to-end p99 (ms)
   1            593/sec                593/sec                  1.67                  2.85
   2            519/sec                259/sec                  2.90                  4.19
   4            512/sec                128/sec                  4.60                  7.42
   8            311/sec                 39/sec                  10.86                19.52
```

**Finding 3 — throughput does not scale with threads in this environment; it
gets worse.** Spec §4.1 states mapping and validation are "stateless and
deterministic per record, which is what allows horizontal scaling by
partition" — and per-record statelessness is true (each thread here has its
own independent engine instances, no shared mutable state). But **aggregate
throughput fell** from ~593/sec at 1 thread to ~311/sec at 8 threads, not
merely flattening — per-thread throughput dropped by roughly 15× over that
range.

This is the one finding in this report that needs follow-up before it
informs any real decision, and I'm not going to claim a root cause I haven't
profiled:

- **Most likely, at least partly:** this is a laptop sharing 12 virtualized
  CPUs across Docker Desktop, this session, and everything else running on
  the machine — not a dedicated, quiet host. Some of the degradation is
  almost certainly host contention, not application contention.
- **A concrete, testable hypothesis for the rest of it:** RDF4J, Jena and/or
  Titanium may hold static/shared state (interned IRIs, a shared document
  loader or context cache, JVM class-loading locks) that serializes
  concurrent calls even across independently-constructed engine instances.
  Nothing in this benchmark isolates that from host contention — it would
  need a profiler (async-profiler/JFR) on a quiet, dedicated multi-core host
  to tell apart "waiting on a lock inside the RDF stack" from "waiting for a
  CPU the host didn't actually give this container."

## Recommendations

1. **Look at `JsonLdSerializer` first**, not the shapes — it's 6–10× the
   cost of mapping and 10–60× the cost of validation at every graph size
   tested. A binary RDF format (spec Q14, Jelly) or a cheaper JSON-LD
   compaction path would move the needle more than any shape optimization
   would.
2. **Do not treat the concurrency numbers above as a scaling model** for
   sizing `replicaCount` / `SEMBUS_STREAM_THREADS` in production
   ([docs/PRODUCTION.md](../PRODUCTION.md)) until Finding 3 is re-tested on
   dedicated hardware with profiling. If it reproduces there, it changes the
   spec's horizontal-scaling assumption (§4.1) materially and needs a design
   conversation, not just a config tweak.
3. **The SHACL scope decision (§8.1: cardinality/datatype/class-membership
   only, no SPARQL constraints) is validated by this data** — Jena's SHACL
   engine is not the bottleneck here, so there's headroom to add more of
   those three constraint kinds without a throughput concern. Adding a
   `sh:sparql` constraint is a different question this benchmark doesn't
   answer — re-run this tool before adopting one.
4. **Re-run this benchmark** whenever the mapping or shapes change
   materially, and whenever `artefacts/manifest.yaml`'s `mappingsVersion` or
   `shapesVersion` bumps for a reason other than a pure rename — regressions
   are cheap to catch here and expensive to find in production.

## Reproducing this report

```bash
./tools/run-benchmark.sh --warmup=3000 --iterations=20000 --orders-per-event=1 --threads=8
./tools/run-benchmark.sh --warmup=1000 --iterations=5000  --orders-per-event=10 --threads=0
```

---

## Correction and re-run — 2026-09-23

**The 10-orders-per-event results above timed non-conformant graphs.** The
synthetic generator gave a repeated box type a different size per order, so
`d:boxshape/box_0` carried two widths/heights/depths and violated
`sh:maxCount 1`; validation therefore also built violation reports. Single
order events were not affected (one box each). Found by a new guard,
`BenchmarkPayloadGeneratorTest`, which asserts every generated event
conforms. Generator fixed (dimensions derived from the box type, each box
type listed once).

Re-run on the same host after the fix and after the spec-conformance
revision ([spec-conformance.md](../spec-conformance.md)), which added the
output contract (§4.3 typed nodes, S8 namespaces) and one domain shape to
validation:

```
single order per event           mean(ms)  p50(ms)  p95(ms)  p99(ms)
mapping (RML/CARML)                 0.212    0.190    0.354    0.480
validation (SHACL + contract)       0.052    0.048    0.078    0.105
serialization (JSON-LD)             1.696    1.632    2.247    3.049
end-to-end                          1.961    1.882    2.657    3.485
Throughput (1 thread): 508 records/sec

10 orders per event (now conformant)
mapping (RML/CARML)                 0.905    0.874    1.079    1.956
validation (SHACL + contract)       0.242    0.232    0.277    0.359
serialization (JSON-LD)            10.109    9.825   12.284   14.631
end-to-end                         11.256   10.955   13.508   15.938
Throughput (1 thread): 88.7 records/sec   (was reported as 79.5)
```

Reading it:

- Validation roughly doubled for single-order events (≈0.025 → ≈0.048 ms
  p50): the price of the output contract and the dangling-reference shape.
  It remains ~2.5% of end-to-end cost.
- The mapping and serialization differences versus the first run are
  within run-to-run variance on this shared laptop (those stages did not
  change).
- **The conclusions stand:** serialization is the dominant cost at both
  sizes (F5), and validation has ample headroom within the v1 constraint
  scope.
