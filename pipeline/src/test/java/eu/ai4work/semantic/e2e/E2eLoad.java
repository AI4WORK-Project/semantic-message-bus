/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.e2e;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import eu.ai4work.semantic.benchmark.BenchmarkPayloadGenerator;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

/**
 * Load driver for the multi-instance / rolling-upgrade scenario (E2E-12,
 * spec §10 P2 exit: "a rolling upgrade to a new ontology version demonstrated
 * with no message loss"). Orchestrated by {@code e2e/run-e2e.sh}:
 *
 * <pre>
 *   produce --run=R --count=N --rate=M [--from=F]  emit events F..N-1 (distinct, conformant) at ~M/s
 *   verify  --run=R --count=N --expect-versions=v1,v2 [--report=file.json]
 * </pre>
 *
 * Every event carries a unique order id derived from the run id and its
 * sequence number, so {@code verify} can prove that each of the N events
 * reached the semantic topic at least once (no loss; at-least-once allows
 * duplicates, which are counted and reported), and which ontology versions
 * processed them (S11 headers — a rolling upgrade must show both).
 */
public final class E2eLoad {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern ORDER = Pattern.compile("d:order/(\\d+)");

    private E2eLoad() {
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = new HashMap<>();
        for (int i = 1; i < args.length; i++) {
            String[] kv = args[i].replaceFirst("^--", "").split("=", 2);
            opts.put(kv[0], kv.length > 1 ? kv[1] : "true");
        }
        E2eEnvironment env = E2eEnvironment.fromEnv();
        long run = Long.parseLong(opts.getOrDefault("run", "1"));
        int count = Integer.parseInt(opts.getOrDefault("count", "3000"));
        switch (args.length > 0 ? args[0] : "") {
            case "produce" -> produce(env, run, Integer.parseInt(opts.getOrDefault("from", "0")), count,
                    Integer.parseInt(opts.getOrDefault("rate", "100")));
            case "verify" -> System.exit(verify(env, run, count,
                    List.of(opts.getOrDefault("expect-versions", "").split(",")),
                    opts.get("report")) ? 0 : 1);
            default -> {
                System.err.println("usage: E2eLoad produce|verify --run=R --count=N [--from=F] [--rate=M] "
                        + "[--expect-versions=a,b] [--report=path]");
                System.exit(2);
            }
        }
    }

    /** Order id of event {@code i} of run {@code run} (unique across runs of the suite). */
    static long orderId(long run, int i) {
        return (run * 1_000_000L + i) * 1000L; // BenchmarkPayloadGenerator: orderId = seq * 1000
    }

    private static void produce(E2eEnvironment env, long run, int from, int count, int rate) throws InterruptedException {
        long intervalNanos = 1_000_000_000L / Math.max(1, rate);
        long start = System.nanoTime();
        try (KafkaHarness kafka = new KafkaHarness(env.bootstrapServers())) {
            for (int i = from; i < count; i++) {
                long seq = run * 1_000_000L + i;
                kafka.send(env.sourceTopic(), ("load-" + run + "-" + i).getBytes(StandardCharsets.UTF_8),
                        BenchmarkPayloadGenerator.singleOrder(seq));
                long due = start + (i - from + 1) * intervalNanos;
                long sleep = due - System.nanoTime();
                if (sleep > 0) {
                    Thread.sleep(sleep / 1_000_000, (int) (sleep % 1_000_000));
                }
                if ((i + 1) % 500 == 0) {
                    System.out.printf("produced %d/%d%n", i + 1, count);
                }
            }
        }
        double seconds = (System.nanoTime() - start) / 1e9;
        System.out.printf("produced events %d..%d in %.1fs (%.1f/s)%n", from, count - 1, seconds, (count - from) / seconds);
    }

    private static boolean verify(E2eEnvironment env, long run, int count, List<String> expectedVersions,
                                  String reportPath) throws Exception {
        long first = orderId(run, 0);
        long last = orderId(run, count - 1);
        Map<Long, Integer> deliveries = new HashMap<>();
        Map<Long, String> versionByOrder = new HashMap<>();
        Map<String, Integer> recordsPerVersion = new TreeMap<>();

        try (KafkaHarness kafka = new KafkaHarness(env.bootstrapServers())) {
            Map<TopicPartition, Long> from = new HashMap<>();
            kafka.endOffsets(env.semanticTopic()).keySet().forEach(tp -> from.put(tp, 0L));
            Map<TopicPartition, Long> end = kafka.endOffsets(env.semanticTopic());
            List<ConsumerRecord<byte[], byte[]>> all = kafka.readUntil(env.semanticTopic(), from,
                    read -> reachedEnd(read, end), Duration.ofMinutes(3));
            for (ConsumerRecord<byte[], byte[]> r : all) {
                Matcher m = ORDER.matcher(new String(r.value(), StandardCharsets.UTF_8));
                if (!m.find()) {
                    continue;
                }
                long id = Long.parseLong(m.group(1));
                if (id < first || id > last) {
                    continue;
                }
                String version = KafkaHarness.header(r, "ai4work.ontology.version");
                deliveries.merge(id, 1, Integer::sum);
                versionByOrder.put(id, version);
                recordsPerVersion.merge(version, 1, Integer::sum);
            }

            Map<TopicPartition, Long> dlqFrom = new HashMap<>();
            kafka.endOffsets(env.deadLetterTopic()).keySet().forEach(tp -> dlqFrom.put(tp, 0L));
            Map<TopicPartition, Long> dlqEnd = kafka.endOffsets(env.deadLetterTopic());
            long runDeadLetters = kafka.readUntil(env.deadLetterTopic(), dlqFrom, read -> reachedEnd(read, dlqEnd),
                            Duration.ofMinutes(1)).stream()
                    .filter(r -> new String(r.value(), StandardCharsets.UTF_8).contains("\"load-" + run + "-")
                            || containsRunOrder(r, first, last))
                    .count();

            TreeSet<Long> missing = new TreeSet<>();
            for (int i = 0; i < count; i++) {
                if (!deliveries.containsKey(orderId(run, i))) {
                    missing.add(orderId(run, i));
                }
            }
            long duplicates = deliveries.values().stream().mapToLong(n -> n - 1).sum();

            // run-e2e.sh produces the last 10% only after the old instance is stopped, so it must
            // all carry the new version. Keep count * 9 / 10 in step with the script's TAIL_FROM.
            String newest = expectedVersions.get(expectedVersions.size() - 1);
            TreeSet<String> tailVersions = new TreeSet<>();
            for (int i = count * 9 / 10; i < count; i++) {
                String v = versionByOrder.get(orderId(run, i));
                if (v != null) {
                    tailVersions.add(v);
                }
            }

            boolean noLoss = missing.isEmpty();
            boolean allVersionsSeen = recordsPerVersion.keySet().containsAll(expectedVersions);
            boolean tailOnNewest = tailVersions.equals(new TreeSet<>(List.of(newest)));
            boolean noDeadLetters = runDeadLetters == 0;

            ObjectNode report = JSON.createObjectNode();
            report.put("run", run);
            report.put("produced", count);
            report.put("distinctDelivered", deliveries.size());
            report.put("duplicates", duplicates);
            report.put("missing", missing.size());
            report.putPOJO("missingSample", missing.stream().limit(20).toList());
            report.putPOJO("recordsPerOntologyVersion", recordsPerVersion);
            report.putPOJO("tailVersions", tailVersions);
            report.put("deadLetters", runDeadLetters);
            report.put("check.noMessageLoss", noLoss);
            report.put("check.bothVersionsObserved", allVersionsSeen);
            report.put("check.tailProcessedByNewVersionOnly", tailOnNewest);
            report.put("check.noDeadLetters", noDeadLetters);
            boolean pass = noLoss && allVersionsSeen && tailOnNewest && noDeadLetters;
            report.put("result", pass ? "PASS" : "FAIL");

            String text = JSON.writerWithDefaultPrettyPrinter().writeValueAsString(report);
            System.out.println(text);
            if (reportPath != null) {
                Files.writeString(Path.of(reportPath), text);
            }
            return pass;
        }
    }

    private static boolean containsRunOrder(ConsumerRecord<byte[], byte[]> r, long first, long last) {
        Matcher m = Pattern.compile("\"order_id\"\\s*:\\s*(\\d+)").matcher(new String(r.value(), StandardCharsets.UTF_8));
        while (m.find()) {
            long id = Long.parseLong(m.group(1));
            if (id >= first && id <= last) {
                return true;
            }
        }
        return false;
    }

    private static boolean reachedEnd(List<ConsumerRecord<byte[], byte[]>> read, Map<TopicPartition, Long> end) {
        Map<TopicPartition, Long> max = new HashMap<>();
        for (ConsumerRecord<byte[], byte[]> r : read) {
            max.merge(new TopicPartition(r.topic(), r.partition()), r.offset() + 1, Math::max);
        }
        return end.entrySet().stream().allMatch(e -> e.getValue() == 0 || max.getOrDefault(e.getKey(), 0L) >= e.getValue());
    }
}
