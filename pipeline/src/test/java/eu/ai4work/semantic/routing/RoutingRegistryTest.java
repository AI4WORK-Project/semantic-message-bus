package eu.ai4work.semantic.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import eu.ai4work.semantic.support.TestArtefacts;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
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

    /** A route map with real, existing artefact files, so only the field under test can fail. */
    private static Map<String, Object> route(String id, String sourceTopic, String semanticTopic) {
        return Map.of("id", id, "sourceTopic", sourceTopic,
                "mapping", "mappings/msws/schedule.rml.ttl",
                "shapes", "shapes/msws/schedule.shapes.ttl",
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
    void rejectsAMissingMappingFile() {
        Path file = Path.of("routing.yaml");
        assertThatThrownBy(() -> RoutingRegistry.parse(Map.of(
                "version", 1,
                "routes", List.of(
                        Map.of("id", "a", "sourceTopic", "t1", "mapping", "mappings/does-not-exist.rml.ttl",
                                "shapes", "shapes/msws/schedule.shapes.ttl", "semanticTopic", "t1.semantic",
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
                                "mapping", "mappings/msws/schedule.yarrrml.yml",
                                "shapes", "shapes/msws/schedule.shapes.ttl",
                                "context", "context/ai4work.context.jsonld",
                                "semanticTopic", "t1.semantic", "deadLetterTopic", "dlq"))),
                TestArtefacts.root(), file);

        assertThat(registry.routes().get(0).mappingFile().toString()).endsWith("schedule.rml.ttl");
    }
}
