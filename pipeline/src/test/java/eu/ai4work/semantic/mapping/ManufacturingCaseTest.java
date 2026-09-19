package eu.ai4work.semantic.mapping;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import eu.ai4work.semantic.serialization.JsonLdSerializer;
import eu.ai4work.semantic.support.TestArtefacts;
import eu.ai4work.semantic.validation.ShapeValidator;
import eu.ai4work.semantic.validation.ValidationOutcome;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonObject;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.jena.rdf.model.Model;
import org.junit.jupiter.api.Test;

/**
 * End-to-end exercise of the manufacturing demonstrator (spec SEM-01 Annex A,
 * S15): a real scheduler payload mapped, validated and serialized, and a
 * deliberately malformed one rejected with a named violated constraint — the
 * P1 exit criterion of §10.
 */
class ManufacturingCaseTest {

    private static final String MAPPING = "mappings/msws/schedule.yarrrml.yml";
    private static final String SHAPES = "shapes/msws/schedule.shapes.ttl";
    private static final String CONTEXT = "context/ai4work.context.jsonld";

    private RmlMappingEngine mapper() {
        return RmlMappingEngine.load(TestArtefacts.resolve(rmlOf(MAPPING)));
    }

    private static String rmlOf(String yarrrmlRelativePath) {
        return yarrrmlRelativePath.replace(".yarrrml.yml", ".rml.ttl");
    }

    @Test
    void mapsValidPayloadToConformantIdiomaticGraph() {
        byte[] payload = TestArtefacts.readTestPayload("valid-schedule.json");
        Model mapped = mapper().map(payload);
        OutputInvariants.requireNoBlankNodes(mapped);

        ValidationOutcome outcome = ShapeValidator.load(TestArtefacts.resolve(SHAPES)).validate(mapped);
        assertThat(outcome.conforms()).as(outcome.summary()).isTrue();

        byte[] jsonLd = JsonLdSerializer.load(TestArtefacts.resolve(CONTEXT), false).serialize(mapped);
        JsonObject doc = Json.createReader(new java.io.ByteArrayInputStream(jsonLd)).readObject();

        assertThat(doc.containsKey("@context")).isTrue();
        JsonArray graph = doc.getJsonArray("@graph");
        assertThat(graph).isNotEmpty();
        List<String> ids = graph.stream()
                .map(node -> node.asJsonObject().getString("@id"))
                .toList();

        assertThat(ids).contains(
                "d:operator/op_1",
                "d:boxtype/box_A",
                "d:boxshape/box_A",
                "d:order/15",
                "d:fillingtask/15",
                "d:replenishtask/15/drawer-3");
    }

    @Test
    void invalidPayloadFailsWithNamedConstraintViolations() {
        byte[] payload = TestArtefacts.readTestPayload("invalid-schedule.json");
        Model mapped = mapper().map(payload);

        ValidationOutcome outcome = ShapeValidator.load(TestArtefacts.resolve(SHAPES)).validate(mapped);

        assertThat(outcome.conforms()).isFalse();
        assertThat(outcome.reportTurtle()).isNotBlank();
        assertThat(outcome.messages()).isNotEmpty();
        // The dead-letter promise (S9) is that the report names what failed,
        // not merely that something did.
        assertThat(outcome.summary()).containsIgnoringCase("box").doesNotContain("NullPointerException");
    }

    @Test
    void reprocessingProducesByteIdenticalOutput() {
        JsonLdSerializer serializer = JsonLdSerializer.load(TestArtefacts.resolve(CONTEXT), false);

        byte[] outputA = serializer.serialize(mapper().map(TestArtefacts.readTestPayload("valid-schedule.json")));
        byte[] outputB = serializer.serialize(mapper().map(TestArtefacts.readTestPayload("valid-schedule.json")));

        assertThat(outputA).isEqualTo(outputB);
    }

    @Test
    void reorderedButEquivalentPayloadProducesTheSameSemantics() {
        JsonLdSerializer serializer = JsonLdSerializer.load(TestArtefacts.resolve(CONTEXT), false);

        byte[] canonical = serializer.serialize(mapper().map(TestArtefacts.readTestPayload("valid-schedule.json")));
        byte[] reordered = serializer.serialize(
                mapper().map(TestArtefacts.readTestPayload("valid-schedule-reordered.json")));

        // §8.3: reprocessing/duplicate delivery must converge on the same
        // individuals. Field/array order in the source JSON is not semantic.
        assertThat(new String(reordered, StandardCharsets.UTF_8))
                .isEqualTo(new String(canonical, StandardCharsets.UTF_8));
    }

    @Test
    void emptyPayloadIsRejectedRatherThanSilentlyMappedToNothing() {
        assertThatThrownBy(() -> mapper().map(new byte[0]))
                .isInstanceOf(MappingException.class);
    }
}
