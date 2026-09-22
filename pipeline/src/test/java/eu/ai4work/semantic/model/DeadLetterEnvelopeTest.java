package eu.ai4work.semantic.model;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/** §4.3 / S9: the original payload travels verbatim, so a replay is byte-exact. */
class DeadLetterEnvelopeTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static JsonNode build(byte[] original, byte[] mapped, String report) throws Exception {
        return JSON.readTree(DeadLetterEnvelope.build("r", "t", 0, 7L, FailureStage.VALIDATION, "why",
                original, mapped, report, "o", "m", "s", "p"));
    }

    @Test
    void jsonThatAParserWouldNormaliseIsKeptByteForByte() throws Exception {
        // Duplicate key, exponent notation, trailing zeros, escaped unicode and
        // irregular whitespace all change under a parse/re-serialize cycle.
        String original = "{ \"a\":1,\"a\" : 2, \"n\": 1.50e3, \"s\": \"caf\\u00e9\" }\n";
        JsonNode envelope = build(original.getBytes(StandardCharsets.UTF_8), null, null);

        assertThat(envelope.get("schema").asText()).isEqualTo(DeadLetterEnvelope.SCHEMA);
        assertThat(envelope.get("originalPayloadEncoding").asText()).isEqualTo("utf-8");
        assertThat(envelope.get("originalPayload").asText()).isEqualTo(original);
        assertThat(DeadLetterEnvelope.originalBytes(envelope))
                .isEqualTo(original.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void bytesThatAreNotUtf8TravelAsBase64AndRoundTrip() throws Exception {
        byte[] original = {(byte) 0xC3, (byte) 0x28, 0x00, (byte) 0xFF};
        JsonNode envelope = build(original, null, null);

        assertThat(envelope.get("originalPayloadEncoding").asText()).isEqualTo("base64");
        assertThat(envelope.has("originalPayload")).isFalse();
        assertThat(DeadLetterEnvelope.originalBytes(envelope)).isEqualTo(original);
    }

    @Test
    void mappedJsonLdAndReportAreIncludedWhenGiven() throws Exception {
        JsonNode envelope = build("{}".getBytes(StandardCharsets.UTF_8),
                "{\"@context\":{},\"@graph\":[]}".getBytes(StandardCharsets.UTF_8), "[] a <x> .");

        assertThat(envelope.get("mappedJsonLd").get("@graph").isArray()).isTrue();
        assertThat(envelope.get("validationReport").asText()).isEqualTo("[] a <x> .");
        assertThat(envelope.get("validationReportFormat").asText()).isEqualTo("text/turtle");
        assertThat(envelope.get("source").get("offset").asLong()).isEqualTo(7L);
    }
}
