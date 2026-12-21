/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.mapping;

import static org.assertj.core.api.Assertions.assertThat;

import eu.ai4work.semantic.serialization.JsonLdSerializer;
import eu.ai4work.semantic.support.TestArtefacts;
import eu.ai4work.semantic.validation.ShapeValidator;
import eu.ai4work.semantic.validation.ValidationOutcome;
import jakarta.json.Json;
import jakarta.json.JsonObject;
import java.io.ByteArrayInputStream;
import org.apache.jena.rdf.model.Model;
import org.junit.jupiter.api.Test;

/**
 * Agriculture demonstrator: a harvest-box transport request (the inputs of the
 * Sliding Work Sharing agriculture scenario) mapped, validated and serialized,
 * and an out-of-range one rejected with the violated rules named.
 */
class AgricultureCaseTest {

    private static final String MAPPING = "mappings/agri/box-transport.rml.ttl";
    private static final String SHAPES = "shapes/agri/box-transport.shapes.ttl";
    private static final String CONTEXT = "context/ai4work.context.jsonld";

    private static Model map(String payload) {
        return RmlMappingEngine.load(TestArtefacts.resolve(MAPPING))
                .map(TestArtefacts.readTestPayload("agriculture", payload));
    }

    private static ValidationOutcome validate(Model mapped) {
        return ShapeValidator.load(TestArtefacts.resolve(SHAPES), TestArtefacts.namespaces()).validate(mapped);
    }

    @Test
    void mapsAValidRequestToAConformantGraph() {
        Model mapped = map("valid-box-request.json");
        OutputInvariants.requireNoBlankNodes(mapped);
        ValidationOutcome outcome = validate(mapped);
        assertThat(outcome.conforms()).as(outcome.summary()).isTrue();

        byte[] jsonLd = JsonLdSerializer.load(TestArtefacts.resolve(CONTEXT), false).serialize(mapped);
        JsonObject doc = Json.createReader(new ByteArrayInputStream(jsonLd)).readObject();
        assertThat(doc.getJsonArray("@graph")).extracting(n -> n.asJsonObject().getString("@id"))
                .containsExactlyInAnyOrder("d:agri/transport/box-0017", "d:agri/worker/w-03", "d:agri/drone/d-1");
        assertThat(new String(jsonLd)).contains("\"agri\"").contains("agri:fatigueLevel");
    }

    @Test
    void outOfRangeValuesAreEachNamed() {
        ValidationOutcome outcome = validate(map("invalid-box-request.json"));

        assertThat(outcome.conforms()).isFalse();
        assertThat(outcome.messages()).anyMatch(m -> m.contains("Distance to the collection point"));
        assertThat(outcome.messages()).anyMatch(m -> m.contains("fatigue level"));
        assertThat(outcome.messages()).anyMatch(m -> m.contains("battery level"));
    }
}
