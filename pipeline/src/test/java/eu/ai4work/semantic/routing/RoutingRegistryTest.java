/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import eu.ai4work.semantic.support.TestArtefacts;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * The routing registry is the mechanism that makes S14 hold at the
 * configuration level: a route must be explicit, unambiguous and non-circular
 * before the topology is even built.
 */
class RoutingRegistryTest {

    @Test
    void loadsTheRealRegistryAndResolvesItsArtefacts() {
        RoutingRegistry registry = RoutingRegistry.load(TestArtefacts.root());

        assertThat(registry.version()).isEqualTo(1);
        List<Route> enabled = registry.enabledRoutes();
        assertThat(enabled).hasSize(1);

        Route route = enabled.get(0);
        assertThat(route.id()).isEqualTo("manufacturing-schedule");
        assertThat(route.sourceTopic()).isEqualTo("mfg.schedule.output");
        assertThat(route.semanticTopic()).isEqualTo("mfg.schedule.output.semantic");
        assertThat(route.deadLetterTopic()).isEqualTo("semantic.dead-letter");
        assertThat(route.mappingFile()).exists();
        assertThat(route.shapesFile()).exists();
        assertThat(route.contextFile()).exists();
    }

    @Test
    void theAgricultureRouteShipsSwitchedOff() {
        Route route = RoutingRegistry.load(TestArtefacts.root()).routes().stream()
                .filter(r -> r.id().equals("agriculture-box-transport")).findFirst().orElseThrow();

        assertThat(route.enabled()).isFalse();
        assertThat(route.sourceTopic()).isEqualTo("agri.box.requests");
        assertThat(route.semanticTopic()).isEqualTo("agri.box.requests.semantic");
        assertThat(route.mappingFile()).exists();
    }

    @Test
    void enableRoutesSwitchesOnARouteTheFileLeavesOff() {
        RoutingRegistry registry = RoutingRegistry.load(TestArtefacts.root(), Set.of("agriculture-box-transport"));

        assertThat(registry.enabledRoutes()).extracting(Route::id)
                .containsExactly("manufacturing-schedule", "agriculture-box-transport");
    }

    @Test
    void enableRoutesRejectsAnUnknownRouteId() {
        assertThatThrownBy(() -> RoutingRegistry.load(TestArtefacts.root(), Set.of("agriculture-typo")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("agriculture-typo")
                .hasMessageContaining("agriculture-box-transport");
    }

    /** A route map with real, existing artefact files, so only the field under test can fail. */
    private static Map<String, Object> route(String id, String sourceTopic, String semanticTopic) {
        return Map.of("id", id, "sourceTopic", sourceTopic,
                "mapping", "mappings/msws/fbk-solution.rml.ttl",
                "shapes", "shapes/msws/fbk-solution.shapes.ttl",
                "context", "context/ai4work.context.jsonld",
                "semanticTopic", semanticTopic,
                "deadLetterTopic", "dlq");
    }

    @Test
    void rejectsDuplicateRouteIds() {
        Path file = Path.of("routing.yaml");
        assertThatThrownBy(() -> RoutingRegistry.parse(Map.of(
                "version", 1,
                "routes", List.of(
                        route("a", "t1", "t1.semantic"),
                        route("a", "t2", "t2.semantic"))),
                TestArtefacts.root(), file))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Duplicate route id");
    }

    @Test
    void rejectsTwoEnabledRoutesClaimingTheSameSourceTopic() {
        Path file = Path.of("routing.yaml");
        assertThatThrownBy(() -> RoutingRegistry.parse(Map.of(
                "version", 1,
                "routes", List.of(
                        route("a", "shared", "a.semantic"),
                        route("b", "shared", "b.semantic"))),
                TestArtefacts.root(), file))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("claimed by more than one enabled route");
    }

    @Test
    void rejectsARouteThatWritesBackToItsOwnSourceTopic() {
        Path file = Path.of("routing.yaml");
        assertThatThrownBy(() -> RoutingRegistry.parse(Map.of(
                "version", 1,
                "routes", List.of(route("a", "loopy", "loopy"))),
                TestArtefacts.root(), file))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("writes back to its own source topic");
    }

    @Test
    void rejectsARouteUsingOneTopicForSemanticAndDeadLetterOutput() {
        Map<String, Object> route = new java.util.HashMap<>(route("a", "t1", "same"));
        route.put("deadLetterTopic", "same");
        assertThatThrownBy(() -> RoutingRegistry.parse(Map.of("version", 1, "routes", List.of(route)),
                TestArtefacts.root(), Path.of("routing.yaml")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("same topic 'same' for semantic and dead-letter output");
    }

    @Test
    void rejectsARouteThatConsumesAnotherRoutesOutput() {
        // S14: the layer consumes original topics only; b reading a's semantic
        // topic would feed JSON-LD into a mapping written for a native format.
        assertThatThrownBy(() -> RoutingRegistry.parse(Map.of("version", 1, "routes", List.of(
                        route("a", "t1", "t1.semantic"),
                        route("b", "t1.semantic", "t1.semantic.semantic"))),
                TestArtefacts.root(), Path.of("routing.yaml")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("output topic of route 'a'");
    }

    @Test
    void rejectsAMissingMappingFile() {
        Path file = Path.of("routing.yaml");
        assertThatThrownBy(() -> RoutingRegistry.parse(Map.of(
                "version", 1,
                "routes", List.of(
                        Map.of("id", "a", "sourceTopic", "t1", "mapping", "mappings/does-not-exist.rml.ttl",
                                "shapes", "shapes/msws/fbk-solution.shapes.ttl", "semanticTopic", "t1.semantic",
                                "deadLetterTopic", "dlq"))),
                TestArtefacts.root(), file))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("missing mapping");
    }

    @Test
    void resolvesAYarrrmlReferenceToItsCompiledRmlSibling() {
        Path file = Path.of("routing.yaml");
        RoutingRegistry registry = RoutingRegistry.parse(Map.of(
                "version", 1,
                "routes", List.of(
                        Map.of("id", "a", "sourceTopic", "t1",
                                "mapping", "mappings/msws/fbk-solution.yarrrml.yml",
                                "shapes", "shapes/msws/fbk-solution.shapes.ttl",
                                "context", "context/ai4work.context.jsonld",
                                "semanticTopic", "t1.semantic", "deadLetterTopic", "dlq"))),
                TestArtefacts.root(), file);

        assertThat(registry.routes().get(0).mappingFile().toString()).endsWith("fbk-solution.rml.ttl");
    }
}
