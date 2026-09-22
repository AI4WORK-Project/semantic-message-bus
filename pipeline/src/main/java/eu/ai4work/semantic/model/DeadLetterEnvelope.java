package eu.ai4work.semantic.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;

/**
 * The dead-letter record of spec SEM-01 §4.3 and S9: the original payload
 * <em>verbatim</em>, the mapped JSON-LD when mapping succeeded, the stage that
 * failed, and the full SHACL report in Turtle.
 *
 * <p>Verbatim is meant literally, because the envelope exists to enable
 * correction and replay (S9, §8.3): {@code originalPayload} is the exact source
 * bytes as a string (they are never re-parsed or pretty-printed, which would
 * silently collapse duplicate keys, reformat numbers or re-escape characters),
 * or {@code originalPayloadBase64} when they are not valid UTF-8.
 * {@code originalPayloadEncoding} says which.
 *
 * <p>{@code mappedJsonLd} is this pipeline's own canonical output, so it is
 * embedded as a JSON object for readability.
 */
public final class DeadLetterEnvelope {

    /** v2: {@code originalPayload} became a verbatim string (v1 embedded re-parsed JSON). */
    public static final String SCHEMA = "ai4work.semantic.dead-letter/v2";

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
        root.put("schema", SCHEMA);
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

        putVerbatim(root, originalPayload);
        if (mappedJsonLd != null) {
            try {
                JsonNode parsed = JSON.readTree(mappedJsonLd);
                root.set("mappedJsonLd", parsed);
            } catch (java.io.IOException e) {
                root.put("mappedJsonLd", new String(mappedJsonLd, StandardCharsets.UTF_8));
            }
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

    private static void putVerbatim(ObjectNode root, byte[] payload) {
        if (payload == null) {
            root.putNull("originalPayload");
            root.put("originalPayloadEncoding", "none");
            return;
        }
        String text = decodeUtf8(payload);
        if (text != null) {
            root.put("originalPayload", text);
            root.put("originalPayloadEncoding", "utf-8");
        } else {
            root.put("originalPayloadBase64", Base64.getEncoder().encodeToString(payload));
            root.put("originalPayloadEncoding", "base64");
        }
    }

    /** Recovers the exact original bytes from an envelope (for replay tooling and tests). */
    public static byte[] originalBytes(JsonNode envelope) {
        String encoding = envelope.path("originalPayloadEncoding").asText();
        return switch (encoding) {
            case "utf-8" -> envelope.get("originalPayload").asText().getBytes(StandardCharsets.UTF_8);
            case "base64" -> Base64.getDecoder().decode(envelope.get("originalPayloadBase64").asText());
            case "none" -> null;
            default -> throw new IllegalArgumentException("Unknown originalPayloadEncoding '" + encoding + "'");
        };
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
