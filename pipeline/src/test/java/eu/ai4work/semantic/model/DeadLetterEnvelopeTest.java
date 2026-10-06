/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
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

    private static JsonNode buildCapped(byte[] original, byte[] mapped, String report, int maxBytes)
            throws Exception {
        byte[] bytes = DeadLetterEnvelope.build("r", "t", 0, 7L, FailureStage.VALIDATION, "why",
                original, mapped, report, "o", "m", "s", "p", maxBytes);
        assertThat(bytes.length).as("envelope size").isLessThanOrEqualTo(maxBytes);
        return JSON.readTree(bytes);
    }

    private static byte[] mappedOf(int bytes) {
        return ("{\"@context\":{},\"@graph\":[{\"@id\":\"" + "x".repeat(bytes) + "\"}]}")
                .getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void anEnvelopeThatFitsIsNotDegraded() throws Exception {
        JsonNode envelope = buildCapped("{}".getBytes(StandardCharsets.UTF_8), mappedOf(100), "report", 10_000);

        assertThat(envelope.has("mappedJsonLd")).isTrue();
        assertThat(envelope.has("mappedJsonLdOmitted")).isFalse();
        assertThat(envelope.has("validationReportTruncated")).isFalse();
    }

    @Test
    void anOversizedEnvelopeDropsTheMappedJsonLdFirst() throws Exception {
        byte[] original = "{\"orders\":[1,2,3]}".getBytes(StandardCharsets.UTF_8);
        JsonNode envelope = buildCapped(original, mappedOf(20_000), "short report", 5_000);

        assertThat(envelope.has("mappedJsonLd")).isFalse();
        assertThat(envelope.get("mappedJsonLdOmitted").asText()).isNotBlank();
        assertThat(envelope.get("validationReport").asText()).isEqualTo("short report");
        assertThat(DeadLetterEnvelope.originalBytes(envelope)).as("replay still possible").isEqualTo(original);
    }

    @Test
    void thenTruncatesTheReportKeepingItsHead() throws Exception {
        byte[] original = "{}".getBytes(StandardCharsets.UTF_8);
        String report = "HEAD-OF-REPORT\n" + "z".repeat(20_000);
        JsonNode envelope = buildCapped(original, mappedOf(20_000), report, 5_000);

        assertThat(envelope.get("validationReport").asText()).startsWith("HEAD-OF-REPORT").contains("truncated");
        assertThat(envelope.get("validationReportTruncated").asText()).isNotBlank();
        assertThat(DeadLetterEnvelope.originalBytes(envelope)).isEqualTo(original);
    }

    @Test
    void omitsTheOriginalOnlyAsALastResortAndSaysWhereToFindIt() throws Exception {
        byte[] original = ("{\"big\":\"" + "y".repeat(20_000) + "\"}").getBytes(StandardCharsets.UTF_8);
        JsonNode envelope = buildCapped(original, null, null, 5_000);

        assertThat(envelope.get("originalPayloadEncoding").asText()).isEqualTo("omitted");
        assertThat(envelope.get("originalPayloadOmitted").asText()).contains("source");
        assertThat(envelope.get("source").get("offset").asLong()).isEqualTo(7L);
        assertThat(DeadLetterEnvelope.originalBytes(envelope)).isNull();
    }
}
