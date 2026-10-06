/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.topology;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import eu.ai4work.semantic.config.ArtefactManifest;
import eu.ai4work.semantic.model.DeadLetterEnvelope;
import eu.ai4work.semantic.model.SemanticHeaders;
import eu.ai4work.semantic.observability.PipelineMetrics;
import eu.ai4work.semantic.routing.Route;
import eu.ai4work.semantic.routing.RoutingRegistry;
import eu.ai4work.semantic.support.TestArtefacts;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.processor.api.MockProcessorContext;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Drives the real topology end to end with {@link TopologyTestDriver}: a
 * conformant message reaches the semantic topic and a non-conformant one the
 * dead-letter topic, both with the headers of spec §4.3 — the P1 exit
 * criterion, without a Kafka cluster — plus the regressions from the
 * spec-conformance review (docs/spec-conformance.md).
 */
class SemanticTopologyBuilderTest {

    private static final String SOURCE_TOPIC = "mfg.schedule.output";
    private static final String SEMANTIC_TOPIC = "mfg.schedule.output.semantic";
    private static final String DEAD_LETTER_TOPIC = "semantic.dead-letter";
    private static final ObjectMapper JSON = new ObjectMapper();

    private ArtefactManifest manifest;
    private RoutingRegistry registry;
    private PipelineMetrics metrics;
    private TopologyTestDriver driver;
    private TestInputTopic<byte[], byte[]> input;
    private TestOutputTopic<byte[], byte[]> semanticOutput;
    private TestOutputTopic<byte[], byte[]> deadLetterOutput;

    @BeforeEach
    void setUp() {
        manifest = ArtefactManifest.load(TestArtefacts.root());
        registry = RoutingRegistry.load(TestArtefacts.root());
        metrics = new PipelineMetrics(manifest, "test");
        Topology topology = new SemanticTopologyBuilder(manifest, metrics, "test", false).build(registry);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:0");
        driver = new TopologyTestDriver(topology, props);

        input = driver.createInputTopic(SOURCE_TOPIC, new ByteArraySerializer(), new ByteArraySerializer());
        semanticOutput = driver.createOutputTopic(SEMANTIC_TOPIC,
                new ByteArrayDeserializer(), new ByteArrayDeserializer());
        deadLetterOutput = driver.createOutputTopic(DEAD_LETTER_TOPIC,
                new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }

    @AfterEach
    void tearDown() {
        if (driver != null) {
            driver.close();
        }
    }

    @Test
    void conformantMessageReachesTheSemanticTopicWithProvenanceHeaders() {
        byte[] key = "schedule-2026-07-09".getBytes(StandardCharsets.UTF_8);
        input.pipeInput(key, TestArtefacts.readTestPayload("valid-schedule.json"));

        assertThat(deadLetterOutput.isEmpty()).isTrue();
        TestRecord<byte[], byte[]> record = semanticOutput.readRecord();
        assertThat(record.key()).as("§4.3: source key unchanged").isEqualTo(key);

        String jsonLd = new String(record.value(), StandardCharsets.UTF_8);
        assertThat(jsonLd).contains("\"@context\"").contains("\"@graph\"").contains("d:order/15");

        Headers headers = record.headers();
        assertThat(header(headers, SemanticHeaders.ROUTE_ID)).isEqualTo("manufacturing-schedule");
        assertThat(header(headers, SemanticHeaders.ONTOLOGY_VERSION)).isEqualTo(manifest.ontologyVersion());
        assertThat(header(headers, SemanticHeaders.MAPPING_VERSION)).isEqualTo(manifest.mappingsVersion());
        assertThat(header(headers, SemanticHeaders.SOURCE_TOPIC)).isEqualTo(SOURCE_TOPIC);
        assertThat(header(headers, SemanticHeaders.SOURCE_PARTITION)).isEqualTo("0");
        assertThat(header(headers, SemanticHeaders.SOURCE_OFFSET)).isEqualTo("0");
        assertThat(header(headers, SemanticHeaders.PIPELINE_VERSION)).isEqualTo("test");
    }

    @Test
    void nonConformantMessageIsQuarantinedWithVerbatimPayloadMappedJsonLdAndReport() throws IOException {
        byte[] original = TestArtefacts.readTestPayload("invalid-schedule.json");
        input.pipeInput(original);

        assertThat(semanticOutput.isEmpty()).isTrue();
        TestRecord<byte[], byte[]> record = deadLetterOutput.readRecord();
        JsonNode envelope = JSON.readTree(record.value());

        assertThat(envelope.get("schema").asText()).isEqualTo(DeadLetterEnvelope.SCHEMA);
        assertThat(envelope.get("failureStage").asText()).isEqualTo("validation");
        assertThat(DeadLetterEnvelope.originalBytes(envelope)).as("§4.3: verbatim").isEqualTo(original);
        assertThat(envelope.get("mappedJsonLd").get("@graph").isArray()).isTrue();
        assertThat(envelope.get("validationReport").asText()).contains("sh:ValidationReport");
        assertThat(header(record.headers(), SemanticHeaders.FAILURE_STAGE)).isEqualTo("validation");
        assertThat(header(record.headers(), SemanticHeaders.FAILURE_REASON)).contains("drawer");
    }

    @Test
    void unparseableMessageIsQuarantinedAtTheMappingStageWithoutMappedJsonLd() throws IOException {
        byte[] original = "{ this is not json".getBytes(StandardCharsets.UTF_8);
        input.pipeInput(original);

        assertThat(semanticOutput.isEmpty()).isTrue();
        TestRecord<byte[], byte[]> record = deadLetterOutput.readRecord();
        JsonNode envelope = JSON.readTree(record.value());
        assertThat(header(record.headers(), SemanticHeaders.FAILURE_STAGE)).isEqualTo("mapping");
        assertThat(envelope.has("mappedJsonLd")).isFalse();
        assertThat(DeadLetterEnvelope.originalBytes(envelope)).isEqualTo(original);
    }

    @Test
    void aDanglingReferenceIsQuarantinedInsteadOfPublishedUntyped() throws IOException {
        input.pipeInput(TestArtefacts.readTestPayload("dangling-replenishment.json"));

        assertThat(semanticOutput.isEmpty()).isTrue();
        JsonNode envelope = JSON.readTree(deadLetterOutput.readRecord().value());
        assertThat(envelope.get("failureStage").asText()).isEqualTo("validation");
        assertThat(envelope.get("failureReason").asText()).contains("fillingtask/99");
    }

    @Test
    void producerHeadersPassThroughButReservedAi4workHeadersAreNotInherited() {
        Headers in = new RecordHeaders();
        in.add("trace-id", "abc-123".getBytes(StandardCharsets.UTF_8));
        in.add(SemanticHeaders.ONTOLOGY_VERSION, "9.9.9-stale".getBytes(StandardCharsets.UTF_8));
        input.pipeInput(new TestRecord<>(null, TestArtefacts.readTestPayload("valid-schedule.json"), in));

        Headers out = semanticOutput.readRecord().headers();
        assertThat(header(out, "trace-id")).isEqualTo("abc-123");
        assertThat(out.headers(SemanticHeaders.ONTOLOGY_VERSION)).hasSize(1);
        assertThat(header(out, SemanticHeaders.ONTOLOGY_VERSION)).isEqualTo(manifest.ontologyVersion());
    }

    @Test
    void metricsCountEveryStageOfSection84() {
        input.pipeInput(TestArtefacts.readTestPayload("valid-schedule.json"));
        input.pipeInput(TestArtefacts.readTestPayload("invalid-schedule.json"));
        input.pipeInput("not json".getBytes(StandardCharsets.UTF_8));

        assertThat(count("sembus.records.consumed")).isEqualTo(3);
        assertThat(count("sembus.records.mapped")).isEqualTo(2);
        assertThat(count("sembus.records.validated")).isEqualTo(2);
        assertThat(count("sembus.records.published")).isEqualTo(1);
        assertThat(metrics.registry().get("sembus.records.dead.lettered").tag("stage", "validation")
                .counter().count()).isEqualTo(1);
        assertThat(metrics.registry().get("sembus.records.dead.lettered").tag("stage", "mapping")
                .counter().count()).isEqualTo(1);
    }

    @Test
    void everyProcessorInstanceOwnsItsOwnEngines() {
        // Regression: engines used to be shared by every processor of a route,
        // i.e. by every stream thread, although they are not thread-safe.
        Route route = registry.enabledRoutes().get(0);
        SemanticTopologyBuilder builder = new SemanticTopologyBuilder(manifest, metrics, "test", false);
        var supplier = builder.processorSupplier(route);

        SemanticProcessor first = (SemanticProcessor) supplier.get();
        SemanticProcessor second = (SemanticProcessor) supplier.get();
        first.init(new MockProcessorContext<>());
        second.init(new MockProcessorContext<>());

        assertThat(first.artefacts()).isNotSameAs(second.artefacts());
        assertThat(first.artefacts().mapper()).isNotSameAs(second.artefacts().mapper());
        assertThat(first.artefacts().validator()).isNotSameAs(second.artefacts().validator());
        assertThat(first.artefacts().serializer()).isNotSameAs(second.artefacts().serializer());
    }

    @Test
    void aBrokenArtefactFailsTheBuildInsteadOfTheStreamThread(@TempDir Path tmp) throws IOException {
        // Regression: artefacts used to load lazily at task init, so a broken
        // shapes file crashed each stream thread on assignment, forever.
        Path root = TestArtefacts.copyTo(tmp);
        Files.writeString(root.resolve("shapes/msws/fbk-solution.shapes.ttl"), "this is not turtle");
        RoutingRegistry broken = RoutingRegistry.load(root);

        assertThatThrownBy(() -> new SemanticTopologyBuilder(manifest, metrics, "test", false).build(broken))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("manufacturing-schedule")
                .hasMessageContaining("shapes");
    }

    @Test
    void aDocumentAboveTheRecordSizeLimitIsQuarantinedInsteadOfFailingTheTask() throws IOException {
        // Regression guard: the producer rejects a record above max.request.size
        // and the stream task would retry the same input forever.
        byte[] original = TestArtefacts.readTestPayload("valid-schedule.json");
        input.pipeInput(original);
        int limit = semanticOutput.readRecord().value().length - 1;   // one byte too small
        driver.close();
        Topology topology = new SemanticTopologyBuilder(manifest, metrics, "test", false, limit).build(registry);
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-app-small");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:0");
        driver = new TopologyTestDriver(topology, props);
        var in = driver.createInputTopic(SOURCE_TOPIC, new ByteArraySerializer(), new ByteArraySerializer());
        var semantic = driver.createOutputTopic(SEMANTIC_TOPIC, new ByteArrayDeserializer(), new ByteArrayDeserializer());
        var dlq = driver.createOutputTopic(DEAD_LETTER_TOPIC, new ByteArrayDeserializer(), new ByteArrayDeserializer());

        in.pipeInput(original);

        assertThat(semantic.isEmpty()).isTrue();
        TestRecord<byte[], byte[]> record = dlq.readRecord();
        assertThat(record.value().length).isLessThanOrEqualTo(limit);
        JsonNode envelope = JSON.readTree(record.value());
        assertThat(envelope.get("failureStage").asText()).isEqualTo("mapping");
        assertThat(envelope.get("failureReason").asText()).contains("SEMBUS_MAX_RECORD_BYTES");
        assertThat(envelope.get("originalPayload").asText()).as("original kept for replay")
                .isEqualTo(new String(original, StandardCharsets.UTF_8));
    }

    private double count(String name) {
        return metrics.registry().get(name).tag("route", "manufacturing-schedule").counter().count();
    }

    private static String header(Headers headers, String name) {
        var header = headers.lastHeader(name);
        assertThat(header).as("header " + name).isNotNull();
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
