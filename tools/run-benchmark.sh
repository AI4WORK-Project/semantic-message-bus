#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
# P2 benchmark runner (spec SEM-01 §8.1, §10): mapping/validation/
# serialization throughput and latency percentiles against the real
# manufacturing mapping and shapes. Not a JUnit test — an on-demand tool.
#
# Usage:
#   ./tools/run-benchmark.sh [-- --warmup=2000 --iterations=20000 \
#                                --orders-per-event=1 --threads=4]
#
# Runs inside the same maven:3.9-eclipse-temurin-21 image used for the rest
# of the build, so results are reproducible without a local JDK, but numbers
# are therefore bounded by whatever host is running Docker (see
# docs/benchmarks/ for the environment a given report was captured on —
# this is a relative/regression tool, not an absolute production number).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EXTRA_ARGS="$*"

docker run --rm \
  -v sembus-m2:/root/.m2 \
  -v "$ROOT":/repo \
  -w /repo/pipeline \
  maven:3.9-eclipse-temurin-21 \
  bash -c "
    mvn -B -q test-compile
    mvn -B -q dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt -Dmdep.includeScope=test
    java -cp \"target/classes:target/test-classes:\$(cat /tmp/cp.txt)\" \
      eu.ai4work.semantic.benchmark.MappingValidationBenchmark ${EXTRA_ARGS}
  "
