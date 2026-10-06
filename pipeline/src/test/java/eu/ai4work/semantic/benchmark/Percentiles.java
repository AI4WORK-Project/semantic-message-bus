/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.benchmark;

import java.util.Arrays;

/**
 * Latency statistics over a batch of nanosecond samples: mean and the
 * percentiles conventionally reported for a latency-sensitive stage
 * (spec SEM-01 §8.1 asks specifically for "latency percentiles").
 *
 * <p>Nearest-rank percentile (no interpolation) — simple, and adequate at
 * the sample sizes this benchmark uses (thousands to tens of thousands).
 */
public record Percentiles(long count, double meanNanos, long p50Nanos, long p95Nanos,
                          long p99Nanos, long p999Nanos, long maxNanos, long minNanos) {

    public static Percentiles of(long[] samplesNanos) {
        long[] sorted = samplesNanos.clone();
        Arrays.sort(sorted);
        int n = sorted.length;
        double mean = Arrays.stream(sorted).average().orElse(0);
        return new Percentiles(n, mean,
                sorted[rank(n, 0.50)], sorted[rank(n, 0.95)], sorted[rank(n, 0.99)],
                sorted[rank(n, 0.999)], sorted[n - 1], sorted[0]);
    }

    private static int rank(int n, double percentile) {
        int idx = (int) Math.ceil(percentile * n) - 1;
        return Math.max(0, Math.min(n - 1, idx));
    }

    private static String ms(long nanos) {
        return String.format("%.3f", nanos / 1_000_000.0);
    }

    /** One row of a fixed-width report table, in milliseconds. */
    public String toRow(String label) {
        return String.format("%-32s %8d %10s %10s %10s %10s %10s %10s",
                label, count, ms((long) meanNanos), ms(p50Nanos), ms(p95Nanos),
                ms(p99Nanos), ms(p999Nanos), ms(maxNanos));
    }

    public static String header() {
        return String.format("%-32s %8s %10s %10s %10s %10s %10s %10s",
                "stage", "n", "mean(ms)", "p50(ms)", "p95(ms)", "p99(ms)", "p99.9(ms)", "max(ms)");
    }
}
