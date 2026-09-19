package eu.ai4work.semantic.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Base64;

/**
 * The dead-letter record of spec SEM-01 §4.3 and S9: the original payload
 * verbatim, the mapped JSON-LD where mapping got that far, the stage that
 * failed, and the full SHACL report in Turtle.
 *
 * <p>Everything needed to answer "why did this message fail validation?" and to
 * replay it after a fix is in the record itself, so the investigation is an
 * inspection of one message rather than a log hunt (§8.4).
 */
public final class DeadLetterEnvelope {

    private static final ObjectMapper JSON = new ObjectMapper();

    private DeadLetterEnvelope() {
    }

    public static byte[] build(
            String routeId,
            String sourceTopic,
            int sourcePartition,
            long sourceOffset,
            FailureStage stage,
            String failureReason,
            byte[] originalPayload,
            byte[] mappedJsonLd,
            String validationReportTurtle,
            String ontologyVersion,
            String mappingVersion,
            String shapesVersion,
            String pipelineVersion) {

        ObjectNode root = JSON.createObjectNode();
        root.put("schema", "ai4work.semantic.dead-letter/v1");
        root.put("routeId", routeId);
        root.put("failureStage", stage.wireName());
        root.put("failureReason", failureReason);
        root.put("occurredAt", Instant.now().toString());

        ObjectNode source = root.putObject("source");
        source.put("topic", sourceTopic);
        source.put("partition", sourcePartition);
        source.put("offset", sourceOffset);

        ObjectNode artefacts = root.putObject("artefacts");
        artefacts.put("ontologyVersion", ontologyVersion);
        artefacts.put("mappingVersion", mappingVersion);
        artefacts.put("shapesVersion", shapesVersion);
        artefacts.put("pipelineVersion", pipelineVersion);

        putPayload(root, "originalPayload", originalPayload);
        if (mappedJsonLd != null) {
            putPayload(root, "mappedJsonLd", mappedJsonLd);
        }
        if (validationReportTurtle != null) {
            root.put("validationReport", validationReportTurtle);
            root.put("validationReportFormat", "text/turtle");
        }
        try {
            return JSON.writerWithDefaultPrettyPrinter().writeValueAsBytes(root);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize dead-letter envelope", e);
        }
    }

    /**
     * Keeps the payload readable when it is JSON — the common case, and the
     * point of a human-inspectable quarantine — while never losing bytes: a
     * payload that is not valid UTF-8 is carried base64-encoded instead.
     */
    private static void putPayload(ObjectNode root, String field, byte[] payload) {
        if (payload == null || payload.length == 0) {
            root.putNull(field);
            return;
        }
        String text = decodeUtf8(payload);
        if (text == null) {
            root.put(field + "Base64", Base64.getEncoder().encodeToString(payload));
            return;
        }
        try {
            JsonNode parsed = JSON.readTree(text);
            root.set(field, parsed);
        } catch (JsonProcessingException notJson) {
            root.put(field, text);
        }
    }

    private static String decodeUtf8(byte[] payload) {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(payload))
                    .toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }
}
