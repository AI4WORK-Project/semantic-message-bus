<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# P2 benchmark — FBK solution contract

**Date:** 2026-09-29
**Scope:** re-run of the [2026-09-21 P2 baseline](P2-manufacturing-shapes-2026-09-21.md)
after the manufacturing route moved from the Annex A payload to FBK's real
solution output (`mappings/msws/fbk-solution.yarrrml.yml` +
`shapes/msws/fbk-solution.shapes.ttl`, findings F8), including the new
cross-node SHACL rules (drawer assignment, disabled drawers, one operator
per order).
**Tool:** `tools/run-benchmark.sh` (unchanged). The payload generator
(`BenchmarkPayloadGenerator`) now emits FBK-shaped schedules: 2 operators,
3 box types, 4 drawers (one disabled), N orders, one replenishment. Every
generated schedule is asserted to conform (`BenchmarkPayloadGeneratorTest`),
so validation times a passing graph, not a report build.

Same host and caveats as the baseline: Apple M4 Pro, Docker Desktop 29.8.0
(12 CPUs to the VM), `maven:3.9-eclipse-temurin-21`, no JVM tuning, no Kafka
in the loop, a laptop that is doing other work. **Use these numbers to
compare stages and spot regressions, not to plan capacity.**

## Results

One record is one schedule. Times are per record, in ms; single thread
unless noted.

| Orders per schedule | Iterations | mapping p50 / p99 | validation p50 / p99 | serialization p50 / p99 | end-to-end mean / p99 | Throughput |
|---|---|---|---|---|---|---|
| 2 | 20,000 | 0.37 / 1.00 | 0.11 / 0.28 | 2.85 / 6.28 | 3.61 / 7.30 | 276 /s |
| 10 | 3,000 | 0.60 / 1.66 | 0.20 / 0.42 | 5.68 / 10.91 | 6.89 / 12.16 | 145 /s |
| 500 | 200 | 14.8 / 23.1 | 6.2 / 13.0 | 230 / 366 | 260 / 391 | 3.8 /s |

With 4 threads, each with its own engines (as the topology runs them):

| Orders per schedule | Aggregate throughput | Per thread |
|---|---|---|
| 2 | 264 /s | 66 /s |
| 10 | 118 /s | 29 /s |
| 500 | 4.0 /s | 1.0 /s |

For comparison, FBK's own 500-order example
(`instance_solution.json`, 124 KB): 3,593 triples, 156 KB compact JSON-LD,
conforms (`tools/check-fbk-contract.sh`).

## What changed since the baseline

1. **Serialization is still the bottleneck, and it grows fastest.** Measured by mean, it is
   85 % of the time at 2 orders and 92 % at 500 (238 ms of 260 ms). Mapping
   and validation together stay under 25 ms even at 500 orders. F5 stands,
   and is now the only stage worth optimising.
2. **The new SHACL rules are cheap.** Validation at 500 orders is 6 ms p50,
   including the `sh:equals` sequence path over every replenishment and the
   `sh:or` over every drawer. The spec's §8.1 SHACL concern still has not
   materialised.
3. **A schedule costs more than an Annex A event** (a 2-order schedule: 3.6 ms
   mean, against 2.0 ms for a 1-order Annex A event on 2026-09-23). The real contract carries drawers, box types and
   operators on every message, a fixed overhead of about ten nodes in the
   generated schedules. That is
   the price of mapping the real payload, not a regression.
4. **Threads still do not scale on this host** (F6): 4 threads deliver about
   the same aggregate throughput as 1. Still unexplained. It needs profiling
   on dedicated hardware before it informs `SEMBUS_STREAM_THREADS`.

## What this means for Q6 / Q11

The scheduler publishes one message per planning run, so throughput is not
the constraint. The practical limits are:

- **latency per schedule:** about 0.25 s (p99 about 0.4 s) at 500 orders on
  this host, growing roughly linearly with order count. The chart's
  `SemanticBusSlowProcessing` alert defaults to 2 s p99 for map + validate;
- **message size:** about 310 bytes of compact JSON-LD per order (156 KB for
  500 orders). At the 1,000,000-byte default of `SEMBUS_MAX_RECORD_BYTES`,
  that caps a schedule at roughly 3,000 orders (half that if pretty-printed).
  Above it, the record is dead-lettered with the size in its reason
  (findings F11).

## Reproducing

```bash
./tools/run-benchmark.sh --warmup=3000 --iterations=20000 --orders-per-event=2 --threads=4
./tools/run-benchmark.sh --warmup=500 --iterations=3000 --orders-per-event=10 --threads=4
./tools/run-benchmark.sh --warmup=30 --iterations=200 --orders-per-event=500 --threads=4
```
