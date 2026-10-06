/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.benchmark;

import eu.ai4work.semantic.mapping.OutputInvariants;
import eu.ai4work.semantic.mapping.RmlMappingEngine;
import eu.ai4work.semantic.serialization.JsonLdSerializer;
import eu.ai4work.semantic.validation.ShapeValidator;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.jena.rdf.model.Model;

/**
 * P2 benchmark (spec SEM-01 §8.1, §10 P2): "Profile mapping and validation
 * throughput with representative volumes" against the real manufacturing
 * mapping and shapes — not a stand-in, not mocked.
 *
 * <p>Not a JUnit test: this is a standalone tool
 * ({@code tools/run-benchmark.sh}), run deliberately and on demand, because
 * a throughput measurement has no pass/fail assertion to make (spec §8.1: no
 * targets exist yet — Q6). Its job is to produce numbers for
 * {@code docs/benchmarks/}, not to gate a build.
 *
 * <p>Each stage is timed separately (mapping, validation, serialization) so
 * a regression can be attributed to one artefact change rather than a
 * generic "got slower". A single-threaded run establishes per-record cost;
 * a multi-threaded run (one full set of engine instances per thread, exactly
 * as the topology does — see {@code RouteArtefacts}, one instance per stream
 * thread) checks whether the per-record cost holds up under the concurrency
 * horizontal scaling actually relies on.
 */
public final class MappingValidationBenchmark {

    private record Engines(RmlMappingEngine mapper, ShapeValidator validator, JsonLdSerializer serializer) {
        static Engines load(Path artefactsDir) {
            return new Engines(
                    RmlMappingEngine.load(artefactsDir.resolve("mappings/msws/fbk-solution.rml.ttl")),
                    ShapeValidator.load(artefactsDir.resolve("shapes/msws/fbk-solution.shapes.ttl"),
                            eu.ai4work.semantic.config.ArtefactManifest.load(artefactsDir).namespaces()),
                    JsonLdSerializer.load(artefactsDir.resolve("context/ai4work.context.jsonld"), false));
        }
    }

    private record StageTimes(long mappingNanos, long validationNanos, long serializationNanos, long totalNanos) {
    }

    public static void main(String[] args) throws Exception {
        Options opts = Options.parse(args);
        Path artefactsDir = opts.artefactsDir;

        System.out.println("AI4Work semantic bus — P2 mapping/validation benchmark");
        System.out.println("artefactsDir=" + artefactsDir.toAbsolutePath());
        System.out.println("warmup=" + opts.warmupIterations + " measured=" + opts.measuredIterations
                + " ordersPerEvent=" + opts.ordersPerEvent + " threads=" + opts.threads);
        System.out.println();

        System.out.println("=== Single-threaded (per-record cost) ===");
        runSingleThreaded(artefactsDir, opts);

        if (opts.threads > 1) {
            System.out.println();
            System.out.println("=== Concurrent: " + opts.threads + " threads, independent engine instances ===");
            runConcurrent(artefactsDir, opts);
        }
    }

    private static void runSingleThreaded(Path artefactsDir, Options opts) {
        Engines engines = Engines.load(artefactsDir);

        // Warmup: let the JIT compile the hot paths before measuring. Discarded.
        for (long i = 0; i < opts.warmupIterations; i++) {
            process(engines, BenchmarkPayloadGenerator.batch(i, opts.ordersPerEvent));
        }

        long[] mapping = new long[opts.measuredIterations];
        long[] validation = new long[opts.measuredIterations];
        long[] serialization = new long[opts.measuredIterations];
        long[] total = new long[opts.measuredIterations];

        long wallClockStart = System.nanoTime();
        for (int i = 0; i < opts.measuredIterations; i++) {
            StageTimes t = process(engines, BenchmarkPayloadGenerator.batch(
                    opts.warmupIterations + i, opts.ordersPerEvent));
            mapping[i] = t.mappingNanos();
            validation[i] = t.validationNanos();
            serialization[i] = t.serializationNanos();
            total[i] = t.totalNanos();
        }
        long wallClockNanos = System.nanoTime() - wallClockStart;

        printReport(mapping, validation, serialization, total, wallClockNanos, opts.measuredIterations, 1);
    }

    private static void runConcurrent(Path artefactsDir, Options opts) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(opts.threads);
        AtomicLong sequence = new AtomicLong(opts.warmupIterations * 2L);
        List<long[]> allTotals = new ArrayList<>();
        int perThread = opts.measuredIterations / opts.threads;

        List<Callable<long[]>> tasks = new ArrayList<>();
        for (int t = 0; t < opts.threads; t++) {
            tasks.add(() -> {
                Engines engines = Engines.load(artefactsDir);
                for (long i = 0; i < opts.warmupIterations; i++) {
                    process(engines, BenchmarkPayloadGenerator.batch(sequence.getAndIncrement(), opts.ordersPerEvent));
                }
                long[] totals = new long[perThread];
                for (int i = 0; i < perThread; i++) {
                    totals[i] = process(engines, BenchmarkPayloadGenerator.batch(
                            sequence.getAndIncrement(), opts.ordersPerEvent)).totalNanos();
                }
                return totals;
            });
        }

        long wallClockStart = System.nanoTime();
        List<Future<long[]>> futures = pool.invokeAll(tasks);
        for (Future<long[]> f : futures) {
            allTotals.add(f.get());
        }
        long wallClockNanos = System.nanoTime() - wallClockStart;
        pool.shutdown();
        pool.awaitTermination(10, TimeUnit.SECONDS);

        long[] combined = allTotals.stream().flatMapToLong(java.util.Arrays::stream).toArray();
        Percentiles p = Percentiles.of(combined);
        double throughput = combined.length / (wallClockNanos / 1_000_000_000.0);
        System.out.println(Percentiles.header());
        System.out.println(p.toRow("end-to-end (all threads)"));
        System.out.printf("Aggregate throughput: %.1f records/sec across %d threads (%.1f/sec/thread)%n",
                throughput, opts.threads, throughput / opts.threads);
    }

    private static StageTimes process(Engines engines, byte[] payload) {
        long t0 = System.nanoTime();
        Model mapped = engines.mapper().map(payload);
        OutputInvariants.requireNoBlankNodes(mapped);
        long t1 = System.nanoTime();

        engines.validator().validate(mapped);
        long t2 = System.nanoTime();

        engines.serializer().serialize(mapped);
        long t3 = System.nanoTime();

        return new StageTimes(t1 - t0, t2 - t1, t3 - t2, t3 - t0);
    }

    private static void printReport(long[] mapping, long[] validation, long[] serialization,
                                    long[] total, long wallClockNanos, int n, int threads) {
        System.out.println(Percentiles.header());
        System.out.println(Percentiles.of(mapping).toRow("mapping (RML/CARML)"));
        System.out.println(Percentiles.of(validation).toRow("validation (SHACL/Jena)"));
        System.out.println(Percentiles.of(serialization).toRow("serialization (JSON-LD)"));
        System.out.println(Percentiles.of(total).toRow("end-to-end"));
        double throughput = n / (wallClockNanos / 1_000_000_000.0) * threads;
        System.out.printf("Throughput: %.1f records/sec (wall clock, %d iteration(s), %d thread(s))%n",
                throughput, n, threads);
    }

    private record Options(Path artefactsDir, int warmupIterations, int measuredIterations,
                           int ordersPerEvent, int threads) {
        static Options parse(String[] args) {
            Path artefactsDir = Path.of("../artefacts");
            int warmup = 2_000;
            int measured = 20_000;
            int ordersPerEvent = 1;
            int threads = 0;
            for (String arg : args) {
                String[] kv = arg.split("=", 2);
                if (kv.length != 2) {
                    continue;
                }
                switch (kv[0]) {
                    case "--artefacts" -> artefactsDir = Path.of(kv[1]);
                    case "--warmup" -> warmup = Integer.parseInt(kv[1]);
                    case "--iterations" -> measured = Integer.parseInt(kv[1]);
                    case "--orders-per-event" -> ordersPerEvent = Integer.parseInt(kv[1]);
                    case "--threads" -> threads = Integer.parseInt(kv[1]);
                    default -> throw new IllegalArgumentException("Unknown option: " + kv[0]);
                }
            }
            return new Options(artefactsDir, warmup, measured, ordersPerEvent, threads);
        }
    }
}
