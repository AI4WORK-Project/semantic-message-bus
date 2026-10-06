/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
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
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFParser;
import org.junit.jupiter.api.Test;

/**
 * End-to-end exercise of the manufacturing demonstrator (S15) on FBK's real
 * solution contract (findings F8 — not the Annex A fragment): a scheduler
 * payload mapped, validated and serialized, and a
 * deliberately malformed one rejected with a named violated constraint — the
 * P1 exit criterion of §10.
 */
class ManufacturingCaseTest {

    private static final String MAPPING = "mappings/msws/fbk-solution.yarrrml.yml";
    private static final String SHAPES = "shapes/msws/fbk-solution.shapes.ttl";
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

        ValidationOutcome outcome = ShapeValidator.load(TestArtefacts.resolve(SHAPES), TestArtefacts.namespaces()).validate(mapped);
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
                "d:operator/0",
                "d:operator/1",
                "d:boxtype/A",
                "d:drawer/4",
                "d:order/15",
                "d:fillingtask/15",
                "d:replenishtask/17/drawer-3");
    }

    @Test
    void invalidPayloadFailsWithNamedConstraintViolations() {
        byte[] payload = TestArtefacts.readTestPayload("invalid-schedule.json");
        Model mapped = mapper().map(payload);

        ValidationOutcome outcome = ShapeValidator.load(TestArtefacts.resolve(SHAPES), TestArtefacts.namespaces()).validate(mapped);

        assertThat(outcome.conforms()).isFalse();
        assertThat(outcome.reportTurtle()).isNotBlank();
        assertThat(outcome.messages()).isNotEmpty();
        // The dead-letter promise (S9) is that the report names what failed,
        // not merely that something did.
        assertThat(outcome.summary()).containsIgnoringCase("drawer").doesNotContain("NullPointerException");
    }

    @Test
    void everyOrderIsAssignedToTheOperatorWhoseListContainsIt() {
        // F1 resolved: FBK's real contract lists orders per operator as an
        // array, so the assignment is mapped (it was unmappable in Annex A).
        Model mapped = mapper().map(TestArtefacts.readTestPayload("valid-schedule.json"));
        org.apache.jena.rdf.model.Property assignedTo =
                mapped.createProperty("https://ontology.ai4work.eu/sws#assignedTo");
        java.util.Map<String, String> assignment = new java.util.TreeMap<>();
        mapped.listStatements(null, assignedTo, (org.apache.jena.rdf.model.RDFNode) null).forEach(st ->
                assignment.put(st.getSubject().getURI().replace("https://data.ai4work.eu/", ""),
                        st.getObject().asResource().getURI().replace("https://data.ai4work.eu/", "")));

        assertThat(assignment).containsExactlyEntriesOf(new java.util.TreeMap<>(java.util.Map.of(
                "fillingtask/15", "operator/0", "fillingtask/17", "operator/0",
                "fillingtask/16", "operator/1", "fillingtask/18", "operator/1")));
    }

    @Test
    void semanticViolationsBeyondAJsonSchemaAreEachNamed() {
        // invalid-schedule.json is valid against FBK's JSON Schema; each
        // violation below needs the graph (cross-record relationships).
        Model mapped = mapper().map(TestArtefacts.readTestPayload("invalid-schedule.json"));
        ValidationOutcome outcome = ShapeValidator.load(TestArtefacts.resolve(SHAPES), TestArtefacts.namespaces())
                .validate(mapped);

        assertThat(outcome.conforms()).isFalse();
        assertThat(outcome.messages()).anyMatch(m -> m.contains("drawer/4")
                && m.contains("disabled drawer must not be assigned a box type"));
        assertThat(outcome.messages()).anyMatch(m -> m.contains("replenishtask/17/drawer-1")
                && m.contains("only be replenished with the box type the schedule assigns"));
        assertThat(outcome.messages()).anyMatch(m -> m.contains("fillingtask/16")
                && m.contains("assigned to exactly one operator"));
        // Box F went to disabled drawer 4 instead of enabled drawer 3, which is left empty.
        assertThat(outcome.messages()).anyMatch(m -> m.contains("drawer/3")
                && m.contains("enabled drawer must be assigned a box type"));
    }

    @Test
    void drawerAndReplenishmentRulesOfFbksValidatorAreEachNamed() {
        // infeasible-drawers.json is valid against FBK's JSON Schema; each defect
        // breaks a rule of FBK's own feasibility validator that the graph can show.
        Model mapped = mapper().map(TestArtefacts.readTestPayload("infeasible-drawers.json"));
        ValidationOutcome outcome = ShapeValidator.load(TestArtefacts.resolve(SHAPES), TestArtefacts.namespaces())
                .validate(mapped);

        assertThat(outcome.conforms()).isFalse();
        assertThat(outcome.messages()).anyMatch(m -> m.contains("drawer/4")
                && m.contains("enabled drawer must be assigned a box type"));
        assertThat(outcome.messages()).anyMatch(m -> m.contains("drawer/3")
                && m.contains("must fit it"));
        assertThat(outcome.messages()).anyMatch(m -> m.contains("fillingtask/17")
                && m.contains("At most one replenishment can start at an order"));
        assertThat(outcome.messages()).anyMatch(m -> m.contains("boxtype/F")
                && m.contains("must be held by at least one drawer"));
        // Nothing else: drawers 1 and 2 (L) fit their boxes, both replenishments
        // target drawers holding box A.
        assertThat(outcome.messages()).noneMatch(m -> m.contains("drawer/1") || m.contains("drawer/2")
                || m.contains("only be replenished with"));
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
    void aReplenishmentForAnOrderNotInTheScheduleIsNonConformant() {
        // Regression: the dependency triples map still emits msws:waitsForTask
        // for order_id 99, whose subject is then an untyped, dangling
        // node that no sh:targetClass shape sees. It used to conform (§4.3).
        Model mapped = mapper().map(TestArtefacts.readTestPayload("dangling-replenishment.json"));

        ValidationOutcome outcome = ShapeValidator.load(TestArtefacts.resolve(SHAPES), TestArtefacts.namespaces())
                .validate(mapped);

        assertThat(outcome.conforms()).isFalse();
        assertThat(outcome.summary()).contains("fillingtask/99");
        assertThat(outcome.reportTurtle())
                .contains("TypedNodeConstraintComponent")
                .contains("order_id must name an order assigned to an operator in the same schedule");
    }

    @Test
    void thePublishedJsonLdIsExactlyTheGraphThatWasValidated() {
        // §4.1 validates "the JSON-LD document"; the pipeline validates the
        // graph and then serializes it. That is only equivalent if
        // serialization is lossless — checked here by reading the published
        // document back and comparing graphs.
        Model mapped = mapper().map(TestArtefacts.readTestPayload("valid-schedule.json"));
        byte[] jsonLd = JsonLdSerializer.load(TestArtefacts.resolve(CONTEXT), false).serialize(mapped);

        Model reread = ModelFactory.createDefaultModel();
        RDFParser.fromString(new String(jsonLd, StandardCharsets.UTF_8), Lang.JSONLD).parse(reread);

        assertThat(reread.isIsomorphicWith(mapped)).as("round trip JSON-LD -> RDF").isTrue();
        assertThat(reread.size()).isEqualTo(mapped.size());
    }

    @Test
    void theValidScheduleMapsToTheReviewedGoldenGraph() {
        Model mapped = mapper().map(TestArtefacts.readTestPayload("valid-schedule.json"));
        Model expected = ModelFactory.createDefaultModel();
        RDFParser.source(TestArtefacts.resolve("tests/manufacturing/valid-schedule.expected.ttl"))
                .lang(Lang.TURTLE).parse(expected);

        assertThat(mapped.isIsomorphicWith(expected))
                .as("mapping output differs from valid-schedule.expected.ttl; if intended, update the golden "
                        + "file and bump mappingsVersion")
                .isTrue();
    }

    @Test
    void emptyPayloadIsRejectedRatherThanSilentlyMappedToNothing() {
        assertThatThrownBy(() -> mapper().map(new byte[0]))
                .isInstanceOf(MappingException.class);
    }
}
