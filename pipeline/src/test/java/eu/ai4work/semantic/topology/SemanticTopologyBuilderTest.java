package eu.ai4work.semantic.topology;

import static org.assertj.core.api.Assertions.assertThat;

import eu.ai4work.semantic.config.ArtefactManifest;
import eu.ai4work.semantic.model.SemanticHeaders;
import eu.ai4work.semantic.observability.PipelineMetrics;
import eu.ai4work.semantic.routing.RoutingRegistry;
import eu.ai4work.semantic.support.TestArtefacts;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Drives the real topology end to end with {@link TopologyTestDriver}: a
 * conformant message reaches the semantic topic and a non-conformant one
 * reaches the dead-letter topic, both carrying the headers of spec §4.3 —
 * the P1 exit criterion of §10, exercised without a Kafka cluster.
 */
class SemanticTopologyBuilderTest {

    private static final String SOURCE_TOPIC = "mfg.schedule.output";
    private static final String SEMANTIC_TOPIC = "mfg.schedule.output.semantic";
    private static final String DEAD_LETTER_TOPIC = "semantic.dead-letter";

    private TopologyTestDriver driver;
    private TestInputTopic<byte[], byte[]> input;
    private TestOutputTopic<byte[], byte[]> semanticOutput;
    private TestOutputTopic<byte[], byte[]> deadLetterOutput;

    @BeforeEach
    void setUp() {
        ArtefactManifest manifest = ArtefactManifest.load(TestArtefacts.root());
        RoutingRegistry registry = RoutingRegistry.load(TestArtefacts.root());
        PipelineMetrics metrics = new PipelineMetrics(manifest, "test");
        Topology topology = new SemanticTopologyBuilder(manifest, metrics, "test", false).build(registry);

        Properties props = new Properties();
        props.put(org.apache.kafka.streams.StreamsConfig.APPLICATION_ID_CONFIG, "test-app");
        props.put(org.apache.kafka.streams.StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:0");
        driver = new TopologyTestDriver(topology, props);

        input = driver.createInputTopic(SOURCE_TOPIC, new ByteArraySerializer(), new ByteArraySerializer());
        semanticOutput = driver.createOutputTopic(SEMANTIC_TOPIC,
                new ByteArrayDeserializer(), new ByteArrayDeserializer());
        deadLetterOutput = driver.createOutputTopic(DEAD_LETTER_TOPIC,
                new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void conformantMessageReachesTheSemanticTopicWithProvenanceHeaders() {
        input.pipeInput(TestArtefacts.readTestPayload("valid-schedule.json"));

        assertThat(semanticOutput.isEmpty()).isFalse();
        assertThat(deadLetterOutput.isEmpty()).isTrue();

        TestRecord<byte[], byte[]> record = semanticOutput.readRecord();
        String jsonLd = new String(record.value(), StandardCharsets.UTF_8);
        assertThat(jsonLd).contains("\"@graph\"").contains("d:order/15");

        Headers headers = record.headers();
        assertThat(header(headers, SemanticHeaders.ROUTE_ID)).isEqualTo("manufacturing-schedule");
        assertThat(header(headers, SemanticHeaders.ONTOLOGY_VERSION)).isEqualTo("0.1.0-placeholder");
        assertThat(header(headers, SemanticHeaders.SOURCE_TOPIC)).isEqualTo(SOURCE_TOPIC);
        assertThat(header(headers, SemanticHeaders.PIPELINE_VERSION)).isEqualTo("test");
    }

    @Test
    void nonConformantMessageIsQuarantinedWithAValidationReport() {
        input.pipeInput(TestArtefacts.readTestPayload("invalid-schedule.json"));

        assertThat(semanticOutput.isEmpty()).isTrue();
        assertThat(deadLetterOutput.isEmpty()).isFalse();

        TestRecord<byte[], byte[]> record = deadLetterOutput.readRecord();
        String envelope = new String(record.value(), StandardCharsets.UTF_8);
        assertThat(envelope).contains("\"failureStage\"").contains("validationReport");

        Headers headers = record.headers();
        assertThat(header(headers, SemanticHeaders.FAILURE_STAGE)).isEqualTo("validation");
        assertThat(header(headers, SemanticHeaders.ROUTE_ID)).isEqualTo("manufacturing-schedule");
    }

    @Test
    void unparseableMessageIsQuarantinedAtTheMappingStage() {
        input.pipeInput("{ this is not json".getBytes(StandardCharsets.UTF_8));

        assertThat(semanticOutput.isEmpty()).isTrue();
        assertThat(deadLetterOutput.isEmpty()).isFalse();

        TestRecord<byte[], byte[]> record = deadLetterOutput.readRecord();
        assertThat(header(record.headers(), SemanticHeaders.FAILURE_STAGE)).isEqualTo("mapping");
    }

    private static String header(Headers headers, String name) {
        var header = headers.lastHeader(name);
        assertThat(header).as("header " + name).isNotNull();
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
