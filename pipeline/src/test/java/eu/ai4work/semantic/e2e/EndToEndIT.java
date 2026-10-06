/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import eu.ai4work.semantic.config.ArtefactManifest;
import eu.ai4work.semantic.model.DeadLetterEnvelope;
import eu.ai4work.semantic.support.TestArtefacts;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFParser;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/**
 * End-to-end functional suite against a running stack: real Kafka broker,
 * real pipeline container, real topics. Each test names the spec clause it
 * demonstrates; the scenario catalogue is docs/testing/E2E-TEST-PLAN.md.
 *
 * <p>Run through {@code e2e/run-e2e.sh}, which provisions the stack and runs
 * {@code mvn test -Pe2e} on the same Docker network.
 */
@Tag("e2e")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class EndToEndIT {

    private static final Duration WAIT = Duration.ofSeconds(60);
    private static final Duration QUIET = Duration.ofSeconds(8);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String ROUTE = "manufacturing-schedule";

    private static E2eEnvironment env;
    private static KafkaHarness kafka;
    private static ArtefactManifest manifest;

    @BeforeAll
    static void connect() {
        env = E2eEnvironment.fromEnv();
        kafka = new KafkaHarness(env.bootstrapServers());
        manifest = ArtefactManifest.load(TestArtefacts.root());
    }

    @AfterAll
    static void disconnect() {
        if (kafka != null) {
            kafka.close();
        }
    }

    // ------------------------------------------------------------------ E2E-00

    @Test
    @Order(0)
    @DisplayName("E2E-00 P0: every instance is ready and reports its pinned artefact versions and routes")
    void adminEndpointsReportPinnedArtefacts() throws Exception {
        for (String url : env.adminUrls()) {
            assertThat(AdminEndpoints.get(url + "/healthz").statusCode()).as(url + "/healthz").isEqualTo(200);
            assertThat(AdminEndpoints.get(url + "/readyz").statusCode()).as(url + "/readyz").isEqualTo(200);

            JsonNode artefacts = JSON.readTree(AdminEndpoints.get(url + "/artefacts").body());
            assertThat(artefacts.get("state").asText()).isEqualTo("RUNNING");
            assertThat(artefacts.at("/artefacts/ontologyVersion").asText()).isEqualTo(manifest.ontologyVersion());
            assertThat(artefacts.at("/artefacts/mappingsVersion").asText()).isEqualTo(manifest.mappingsVersion());
            assertThat(artefacts.at("/artefacts/shapesVersion").asText()).isEqualTo(manifest.shapesVersion());
            assertThat(artefacts.get("routes").get(0).get("sourceTopic").asText()).isEqualTo(env.sourceTopic());

            String metrics = AdminEndpoints.get(url + "/metrics").body();
            assertThat(metrics).contains("sembus_build_info").contains("ontology_version=\"" + manifest.ontologyVersion());
        }
    }

    // ------------------------------------------------------------------ E2E-01

    @Test
    @Order(1)
    @DisplayName("E2E-01 P1/§4.3/S7: a real scheduler message yields valid JSON-LD with the expected graph and headers")
    void conformantMessageIsPublishedAsTheExpectedGraph() throws Exception {
        byte[] key = ("e2e-01-" + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8);
        Map<TopicPartition, Long> from = kafka.endOffsets(env.semanticTopic());
        RecordMetadata sent = kafka.send(env.sourceTopic(), key, TestArtefacts.readTestPayload("valid-schedule.json"));

        ConsumerRecord<byte[], byte[]> out = kafka.outputFor(env.semanticTopic(), from, sent, WAIT)
                .orElseThrow(() -> new AssertionError("no semantic record for " + sent));

        // §4.3 key unchanged; same partition count => same partition, so ordering holds.
        assertThat(out.key()).isEqualTo(key);
        assertThat(out.partition()).isEqualTo(sent.partition());

        // §4.3 value: JSON-LD with @context and typed nodes each carrying an @id.
        JsonNode doc = JSON.readTree(out.value());
        assertThat(doc.has("@context")).isTrue();
        for (JsonNode node : doc.get("@graph")) {
            assertThat(node.has("@id")).as("node has @id: " + node).isTrue();
            assertThat(node.has("@type")).as("node has @type: " + node).isTrue();
            assertThat(node.get("@id").asText()).as("S7: no blank nodes").doesNotStartWith("_:");
        }

        // The graph is exactly the reviewed golden graph (Annex A, with documented deviations).
        Model published = ModelFactory.createDefaultModel();
        RDFParser.fromString(new String(out.value(), StandardCharsets.UTF_8), Lang.JSONLD).parse(published);
        Model expected = ModelFactory.createDefaultModel();
        RDFParser.source(TestArtefacts.resolve("tests/manufacturing/valid-schedule.expected.ttl"))
                .lang(Lang.TURTLE).parse(expected);
        assertThat(published.isIsomorphicWith(expected)).as("published graph == golden graph").isTrue();

        // §4.3 / S11 headers.
        assertThat(KafkaHarness.header(out, "ai4work.route.id")).isEqualTo(ROUTE);
        assertThat(KafkaHarness.header(out, "ai4work.ontology.version")).isEqualTo(manifest.ontologyVersion());
        assertThat(KafkaHarness.header(out, "ai4work.mapping.version")).isEqualTo(manifest.mappingsVersion());
        assertThat(KafkaHarness.header(out, "ai4work.shapes.version")).isEqualTo(manifest.shapesVersion());
        assertThat(KafkaHarness.header(out, "ai4work.pipeline.version")).isNotBlank();
    }

    // ------------------------------------------------------------------ E2E-02

    @Test
    @Order(2)
    @DisplayName("E2E-02 P1/S9: a message violating the shapes lands in the dead-letter topic with a report naming the constraint")
    void shapeViolationIsQuarantinedWithReport() throws Exception {
        byte[] original = TestArtefacts.readTestPayload("invalid-schedule.json");
        Map<TopicPartition, Long> semanticFrom = kafka.endOffsets(env.semanticTopic());
        Map<TopicPartition, Long> dlqFrom = kafka.endOffsets(env.deadLetterTopic());
        RecordMetadata sent = kafka.send(env.sourceTopic(), "e2e-02".getBytes(StandardCharsets.UTF_8), original);

        ConsumerRecord<byte[], byte[]> dead = kafka.outputFor(env.deadLetterTopic(), dlqFrom, sent, WAIT)
                .orElseThrow(() -> new AssertionError("no dead-letter record for " + sent));
        JsonNode envelope = JSON.readTree(dead.value());

        assertThat(envelope.get("schema").asText()).isEqualTo(DeadLetterEnvelope.SCHEMA);
        assertThat(envelope.get("failureStage").asText()).isEqualTo("validation");
        assertThat(DeadLetterEnvelope.originalBytes(envelope)).as("§4.3 verbatim payload").isEqualTo(original);
        assertThat(envelope.get("mappedJsonLd").get("@graph").isArray()).as("mapped JSON-LD attached").isTrue();
        assertThat(envelope.get("validationReportFormat").asText()).isEqualTo("text/turtle");

        Model report = ModelFactory.createDefaultModel();
        RDFParser.fromString(envelope.get("validationReport").asText(), Lang.TURTLE).parse(report);
        String reportText = envelope.get("validationReport").asText();
        // Three violations a JSON Schema check would not catch (FBK's schema accepts this payload).
        assertThat(reportText).contains("sh:conforms  false")
                .contains("disabled drawer must not be assigned a box type")
                .contains("only be replenished with the box type the schedule assigns")
                .contains("assigned to exactly one operator");

        assertThat(KafkaHarness.header(dead, "ai4work.failure.stage")).isEqualTo("validation");
        assertThat(KafkaHarness.header(dead, "ai4work.failure.reason")).contains("drawer");
        assertThat(kafka.outputFor(env.semanticTopic(), semanticFrom, sent, QUIET))
                .as("nothing on the semantic topic").isEmpty();
    }

    // ------------------------------------------------------------------ E2E-03

    @Test
    @Order(3)
    @DisplayName("E2E-03 §4.3: an unparseable message is quarantined at the mapping stage, verbatim")
    void unparseableMessageIsQuarantinedAtMapping() throws Exception {
        byte[] original = "{\"schedule_date\": \"2026-07-09\", truncated".getBytes(StandardCharsets.UTF_8);
        Map<TopicPartition, Long> dlqFrom = kafka.endOffsets(env.deadLetterTopic());
        RecordMetadata sent = kafka.send(env.sourceTopic(), null, original);

        ConsumerRecord<byte[], byte[]> dead = kafka.outputFor(env.deadLetterTopic(), dlqFrom, sent, WAIT)
                .orElseThrow(() -> new AssertionError("no dead-letter record for " + sent));
        JsonNode envelope = JSON.readTree(dead.value());

        assertThat(envelope.get("failureStage").asText()).isEqualTo("mapping");
        assertThat(envelope.has("mappedJsonLd")).isFalse();
        assertThat(envelope.has("validationReport")).isFalse();
        assertThat(DeadLetterEnvelope.originalBytes(envelope)).isEqualTo(original);
    }

    // ------------------------------------------------------------------ E2E-04

    @Test
    @Order(4)
    @DisplayName("E2E-04 §4.3: a dangling reference (untyped node) is quarantined, not published")
    void danglingReferenceIsQuarantined() throws Exception {
        Map<TopicPartition, Long> semanticFrom = kafka.endOffsets(env.semanticTopic());
        Map<TopicPartition, Long> dlqFrom = kafka.endOffsets(env.deadLetterTopic());
        RecordMetadata sent = kafka.send(env.sourceTopic(), null,
                TestArtefacts.readTestPayload("dangling-replenishment.json"));

        ConsumerRecord<byte[], byte[]> dead = kafka.outputFor(env.deadLetterTopic(), dlqFrom, sent, WAIT)
                .orElseThrow(() -> new AssertionError("no dead-letter record for " + sent));
        String report = JSON.readTree(dead.value()).get("validationReport").asText();
        assertThat(report).contains("TypedNodeConstraintComponent").contains("fillingtask/99");
        assertThat(kafka.outputFor(env.semanticTopic(), semanticFrom, sent, QUIET)).isEmpty();
    }

    // ------------------------------------------------------------------ E2E-05

    @Test
    @Order(5)
    @DisplayName("E2E-05 §8.3/S7: reprocessing and equivalent re-encodings converge on byte-identical output")
    void reprocessingIsIdempotent() throws Exception {
        Map<TopicPartition, Long> from = kafka.endOffsets(env.semanticTopic());
        byte[] payload = TestArtefacts.readTestPayload("valid-schedule.json");
        RecordMetadata first = kafka.send(env.sourceTopic(), null, payload);
        RecordMetadata duplicate = kafka.send(env.sourceTopic(), null, payload);
        RecordMetadata reordered = kafka.send(env.sourceTopic(), null,
                TestArtefacts.readTestPayload("valid-schedule-reordered.json"));

        byte[] a = kafka.outputFor(env.semanticTopic(), from, first, WAIT).orElseThrow().value();
        byte[] b = kafka.outputFor(env.semanticTopic(), from, duplicate, WAIT).orElseThrow().value();
        byte[] c = kafka.outputFor(env.semanticTopic(), from, reordered, WAIT).orElseThrow().value();

        assertThat(b).as("duplicate delivery").isEqualTo(a);
        assertThat(c).as("same event, different field/array order").isEqualTo(a);
    }

    // ------------------------------------------------------------------ E2E-06

    @Test
    @Order(6)
    @DisplayName("E2E-06 S9/§8.3: a dead-lettered message can be corrected and replayed through the source topic")
    void deadLetterCorrectionAndReplay() throws Exception {
        byte[] original = TestArtefacts.readTestPayload("invalid-schedule.json");
        Map<TopicPartition, Long> dlqFrom = kafka.endOffsets(env.deadLetterTopic());
        RecordMetadata failed = kafka.send(env.sourceTopic(), "e2e-06".getBytes(StandardCharsets.UTF_8), original);
        JsonNode envelope = JSON.readTree(
                kafka.outputFor(env.deadLetterTopic(), dlqFrom, failed, WAIT).orElseThrow().value());

        // The operator works from the envelope alone (runbook): recover the exact payload, fix it.
        byte[] recovered = DeadLetterEnvelope.originalBytes(envelope);
        assertThat(recovered).isEqualTo(original);
        ObjectNode fixed = (ObjectNode) JSON.readTree(recovered);
        ((ObjectNode) fixed.at("/drawer_box_mapping/2")).put("drawer", 3);   // F goes to enabled drawer 3
        ((ObjectNode) fixed.at("/replenishments/0")).put("drawer", 3);       // replenish the drawer holding F
        ((com.fasterxml.jackson.databind.node.ArrayNode) fixed.at("/operator_order_lists/1/orders")).remove(0);
                                                                              // order 16 assigned once

        Map<TopicPartition, Long> semanticFrom = kafka.endOffsets(env.semanticTopic());
        RecordMetadata replayed = kafka.send(env.sourceTopic(), "e2e-06".getBytes(StandardCharsets.UTF_8),
                JSON.writeValueAsBytes(fixed));

        ConsumerRecord<byte[], byte[]> out = kafka.outputFor(env.semanticTopic(), semanticFrom, replayed, WAIT)
                .orElseThrow(() -> new AssertionError("corrected message was not published"));
        assertThat(new String(out.value(), StandardCharsets.UTF_8)).contains("d:order/16")
                .contains("d:replenishtask/17/drawer-3");
    }

    // ------------------------------------------------------------------ E2E-07

    @Test
    @Order(7)
    @DisplayName("E2E-07 S14: source topics are untouched and unrouted topics are never consumed")
    void theLayerIsNonInvasive() throws Exception {
        // (a) The source record is still there, byte for byte, and the layer wrote nothing to the source topic.
        Map<TopicPartition, Long> sourceBefore = kafka.endOffsets(env.sourceTopic());
        byte[] payload = TestArtefacts.readTestPayload("valid-schedule.json");
        RecordMetadata sent = kafka.send(env.sourceTopic(), null, payload);
        Map<TopicPartition, Long> semanticFrom = kafka.endOffsets(env.semanticTopic());
        kafka.outputFor(env.semanticTopic(), semanticFrom, sent, WAIT);
        Thread.sleep(QUIET.toMillis());

        Map<TopicPartition, Long> sourceAfter = kafka.endOffsets(env.sourceTopic());
        long grown = sourceAfter.entrySet().stream()
                .mapToLong(e -> e.getValue() - sourceBefore.getOrDefault(e.getKey(), 0L)).sum();
        assertThat(grown).as("records added to the source topic").isEqualTo(1);

        TopicPartition tp = new TopicPartition(env.sourceTopic(), sent.partition());
        List<ConsumerRecord<byte[], byte[]>> reread = kafka.readUntil(env.sourceTopic(),
                Map.of(tp, sent.offset()), r -> !r.isEmpty(), WAIT);
        assertThat(reread.get(0).value()).as("source record unchanged").isEqualTo(payload);

        // (b) A topic absent from the routing registry is never subscribed.
        Map<TopicPartition, Long> dlqFrom = kafka.endOffsets(env.deadLetterTopic());
        Map<TopicPartition, Long> semFrom = kafka.endOffsets(env.semanticTopic());
        RecordMetadata unrouted = kafka.send(env.unroutedTopic(), null, payload);
        assertThat(kafka.outputFor(env.semanticTopic(), semFrom, unrouted, QUIET)).isEmpty();
        assertThat(kafka.outputFor(env.deadLetterTopic(), dlqFrom, unrouted, Duration.ofSeconds(1))).isEmpty();

        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, env.bootstrapServers()))) {
            Set<String> consumedTopics = new java.util.TreeSet<>();
            java.time.Instant deadline = java.time.Instant.now().plus(WAIT);
            while (!consumedTopics.contains(env.sourceTopic()) && java.time.Instant.now().isBefore(deadline)) {
                Map<TopicPartition, OffsetAndMetadata> committed = admin
                        .listConsumerGroupOffsets(env.applicationId()).partitionsToOffsetAndMetadata().get();
                committed.keySet().forEach(p -> consumedTopics.add(p.topic()));
                Thread.sleep(1000);
            }
            assertThat(consumedTopics).as("topics the pipeline's consumer group has consumed")
                    .contains(env.sourceTopic())
                    .doesNotContain(env.unroutedTopic(), env.semanticTopic(), env.deadLetterTopic());
        }
    }

    // ------------------------------------------------------------------ E2E-08

    @Test
    @Order(8)
    @DisplayName("E2E-08 S11/S14: producer headers pass through; reserved ai4work.* headers are never inherited")
    void headersArePassedThroughAndProvenanceCannotBeSpoofed() throws Exception {
        RecordHeaders headers = new RecordHeaders();
        headers.add("traceparent", "00-e2e-08".getBytes(StandardCharsets.UTF_8));
        headers.add("ai4work.ontology.version", "0.0.0-spoofed".getBytes(StandardCharsets.UTF_8));
        headers.add("ai4work.source.offset", "-42".getBytes(StandardCharsets.UTF_8));
        Map<TopicPartition, Long> from = kafka.endOffsets(env.semanticTopic());
        RecordMetadata sent = kafka.send(env.sourceTopic(), null, TestArtefacts.readTestPayload("valid-schedule.json"),
                headers);

        ConsumerRecord<byte[], byte[]> out = kafka.outputFor(env.semanticTopic(), from, sent, WAIT).orElseThrow();
        assertThat(KafkaHarness.header(out, "traceparent")).isEqualTo("00-e2e-08");
        assertThat(KafkaHarness.headerCount(out, "ai4work.ontology.version")).isEqualTo(1);
        assertThat(KafkaHarness.header(out, "ai4work.ontology.version")).isEqualTo(manifest.ontologyVersion());
        assertThat(KafkaHarness.headerCount(out, "ai4work.source.offset")).isEqualTo(1);
    }

    // ------------------------------------------------------------------ E2E-09

    @Test
    @Order(9)
    @DisplayName("E2E-09 §8.4: consumed/mapped/validated/published/dead-lettered counters track what happened")
    void metricsTrackEveryStage() throws Exception {
        Map<String, Double> before = counters();
        Map<TopicPartition, Long> semFrom = kafka.endOffsets(env.semanticTopic());
        Map<TopicPartition, Long> dlqFrom = kafka.endOffsets(env.deadLetterTopic());

        RecordMetadata ok = kafka.send(env.sourceTopic(), null, TestArtefacts.readTestPayload("valid-schedule.json"));
        RecordMetadata bad = kafka.send(env.sourceTopic(), null, TestArtefacts.readTestPayload("invalid-schedule.json"));
        RecordMetadata junk = kafka.send(env.sourceTopic(), null, "junk".getBytes(StandardCharsets.UTF_8));
        kafka.outputFor(env.semanticTopic(), semFrom, ok, WAIT).orElseThrow();
        kafka.outputFor(env.deadLetterTopic(), dlqFrom, bad, WAIT).orElseThrow();
        kafka.outputFor(env.deadLetterTopic(), dlqFrom, junk, WAIT).orElseThrow();

        Map<String, Double> after = counters();
        assertThat(after.get("consumed") - before.get("consumed")).isEqualTo(3);
        assertThat(after.get("mapped") - before.get("mapped")).isEqualTo(2);
        assertThat(after.get("validated") - before.get("validated")).isEqualTo(2);
        assertThat(after.get("published") - before.get("published")).isEqualTo(1);
        assertThat(after.get("deadValidation") - before.get("deadValidation")).isEqualTo(1);
        assertThat(after.get("deadMapping") - before.get("deadMapping")).isEqualTo(1);
    }

    // ------------------------------------------------------------------ E2E-10

    @Test
    @Order(10)
    @DisplayName("E2E-10 P3: a downstream consumer reacts to ontology-typed events and alerts the right operator")
    void referenceConsumerReactsToTypedEvents() throws Exception {
        ReplenishmentAlertConsumer consumer = new ReplenishmentAlertConsumer(env.bootstrapServers(),
                env.semanticTopic(), env.alertTopic(), "e2e-alerts-" + UUID.randomUUID());
        Thread thread = new Thread(consumer, "e2e-alert-consumer");
        thread.start();
        try {
            assertThat(consumer.awaitAssignment(WAIT)).as("consumer assigned").isTrue();
            Map<TopicPartition, Long> alertFrom = kafka.endOffsets(env.alertTopic());
            kafka.send(env.sourceTopic(), null, TestArtefacts.readTestPayload("valid-schedule.json"));

            List<ConsumerRecord<byte[], byte[]>> alerts = kafka.readUntil(env.alertTopic(), alertFrom,
                    read -> read.stream().anyMatch(r -> new String(r.value(), StandardCharsets.UTF_8)
                            .contains("replenishtask/17/drawer-3")), WAIT);
            JsonNode alert = null;
            for (ConsumerRecord<byte[], byte[]> r : alerts) {
                JsonNode candidate = JSON.readTree(r.value());
                if (candidate.get("task").asText().endsWith("replenishtask/17/drawer-3")) {
                    alert = candidate;
                }
            }
            assertThat(alert).as("alert produced by the reference consumer").isNotNull();
            assertThat(alert.get("drawer").asInt()).isEqualTo(3);
            assertThat(alert.get("replenishWith").asText()).isEqualTo("https://data.ai4work.eu/boxtype/F");
            // Addressed to the operator whose filling task waits for this replenishment.
            assertThat(alert.get("blockedTask").asText()).isEqualTo("https://data.ai4work.eu/fillingtask/17");
            assertThat(alert.get("operator").asText()).isEqualTo("https://data.ai4work.eu/operator/0");
            assertThat(alert.get("sourceOntologyVersion").asText()).isEqualTo(manifest.ontologyVersion());
        } finally {
            consumer.stop();
            thread.join(10_000);
        }
    }

    // ------------------------------------------------------------------ E2E-11

    @Test
    @Order(11)
    @DisplayName("E2E-11 §4.3: keys, partitions and per-key order are preserved across partitions")
    void partitioningAndPerKeyOrderArePreserved() throws Exception {
        Map<TopicPartition, Long> from = kafka.endOffsets(env.semanticTopic());
        String run = UUID.randomUUID().toString().substring(0, 8);
        Map<String, List<Long>> producedOrderIdsByKey = new LinkedHashMap<>();
        List<RecordMetadata> sent = new ArrayList<>();
        long base = System.currentTimeMillis() % 1_000_000;
        for (int k = 0; k < 6; k++) {
            String key = "e2e-11-" + run + "-" + k;
            for (int i = 0; i < 3; i++) {
                long seq = base * 100 + k * 10 + i;
                byte[] payload = eu.ai4work.semantic.benchmark.BenchmarkPayloadGenerator.singleOrder(seq);
                sent.add(kafka.send(env.sourceTopic(), key.getBytes(StandardCharsets.UTF_8), payload));
                producedOrderIdsByKey.computeIfAbsent(key, x -> new ArrayList<>()).add(seq * 1000);
            }
        }

        List<ConsumerRecord<byte[], byte[]>> read = kafka.readUntil(env.semanticTopic(), from,
                r -> sent.stream().allMatch(s -> r.stream().anyMatch(o -> KafkaHarness.isOutputOf(o, s))), WAIT);

        Map<String, List<Long>> publishedOrderIdsByKey = new HashMap<>();
        Pattern orderIri = Pattern.compile("d:order/(\\d+)");
        for (RecordMetadata s : sent) {
            ConsumerRecord<byte[], byte[]> out = read.stream().filter(o -> KafkaHarness.isOutputOf(o, s))
                    .findFirst().orElseThrow(() -> new AssertionError("missing output for " + s));
            assertThat(out.partition()).as("partition preserved").isEqualTo(s.partition());
            Matcher m = orderIri.matcher(new String(out.value(), StandardCharsets.UTF_8));
            assertThat(m.find()).isTrue();
            publishedOrderIdsByKey.computeIfAbsent(new String(out.key(), StandardCharsets.UTF_8), x -> new ArrayList<>())
                    .add(Long.parseLong(m.group(1)));
        }
        // Per-key order: outputs of one key, in offset order, carry the order ids in production order.
        for (Map.Entry<String, List<Long>> e : producedOrderIdsByKey.entrySet()) {
            List<Long> inOffsetOrder = read.stream()
                    .filter(o -> e.getKey().equals(new String(o.key(), StandardCharsets.UTF_8)))
                    .sorted(java.util.Comparator.comparingLong(ConsumerRecord::offset))
                    .map(o -> {
                        Matcher m = orderIri.matcher(new String(o.value(), StandardCharsets.UTF_8));
                        m.find();
                        return Long.parseLong(m.group(1));
                    }).toList();
            assertThat(inOffsetOrder).as("per-key order for " + e.getKey()).containsExactlyElementsOf(e.getValue());
        }
    }

    private Map<String, Double> counters() {
        Map<String, String> route = Map.of("route", ROUTE);
        Map<String, Double> c = new HashMap<>();
        c.put("consumed", AdminEndpoints.metric(env.adminUrls(), "sembus_records_consumed_total", route));
        c.put("mapped", AdminEndpoints.metric(env.adminUrls(), "sembus_records_mapped_total", route));
        c.put("validated", AdminEndpoints.metric(env.adminUrls(), "sembus_records_validated_total", route));
        c.put("published", AdminEndpoints.metric(env.adminUrls(), "sembus_records_published_total", route));
        c.put("deadValidation", AdminEndpoints.metric(env.adminUrls(), "sembus_records_dead_lettered_total",
                Map.of("route", ROUTE, "stage", "validation")));
        c.put("deadMapping", AdminEndpoints.metric(env.adminUrls(), "sembus_records_dead_lettered_total",
                Map.of("route", ROUTE, "stage", "mapping")));
        return c;
    }
}
