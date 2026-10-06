/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.mapping;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import eu.ai4work.semantic.serialization.JsonLdSerializer;
import eu.ai4work.semantic.support.TestArtefacts;
import eu.ai4work.semantic.validation.ShapeValidator;
import eu.ai4work.semantic.validation.ValidationOutcome;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.rdf.model.ResourceFactory;
import org.apache.jena.vocabulary.RDF;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

/**
 * Runs the scheduler's <em>own</em> example output (FBK
 * manufacturing-scheduler, {@code examples/instances/*solution*.json}) through
 * the manufacturing route — the check that caught finding F8, where the spec's
 * Annex A example and the real contract had drifted apart.
 *
 * <p>Needs a checkout of the FBK repository, so it only runs when
 * {@code -Dfbk.dir=<checkout>} is set (optionally with {@code -Dfbk.solutions=<dir>} for extra solver output); {@code tools/check-fbk-contract.sh}
 * does that at the pinned commit. Without it the test is skipped, not failed.
 */
class FbkUpstreamContractTest {

    private static final String MSWS = "https://ontology.ai4work.eu/msws#";
    private static final String SWS = "https://ontology.ai4work.eu/sws#";
    private static final ObjectMapper JSON = new ObjectMapper();

    @TestFactory
    Stream<DynamicTest> everyUpstreamSolutionExampleMapsToAConformantGraph() throws IOException {
        String dir = System.getProperty("fbk.dir", "");
        assumeTrue(!dir.isBlank(), "set -Dfbk.dir to an FBK manufacturing-scheduler checkout");

        List<Path> solutions;
        try (Stream<Path> files = Files.walk(Path.of(dir, "examples"))) {
            solutions = files
                    .filter(p -> p.getFileName().toString().matches(".*solution.*\\.json"))
                    .filter(p -> !p.getFileName().toString().contains("schema"))
                    // Annotated copies carry explanatory keys, not the wire contract.
                    .filter(p -> !p.getFileName().toString().contains("annotated"))
                    .sorted()
                    .toList();
        }
        assertThat(solutions).as("solution examples under " + dir).isNotEmpty();

        // Real solver output (e.g. responses of FBK's POST /schedule for tests/instances/*.json),
        // kept outside the FBK checkout; see docs/testing/fbk-contract.md.
        String extra = System.getProperty("fbk.solutions", "");
        if (!extra.isBlank()) {
            List<Path> generated;
            try (Stream<Path> files = Files.list(Path.of(extra))) {
                generated = files.filter(p -> p.getFileName().toString().endsWith(".json")).sorted().toList();
            }
            assertThat(generated).as("solution files under " + extra).isNotEmpty();
            solutions = Stream.concat(solutions.stream(), generated.stream()).toList();
        }
        return solutions.stream().map(p -> DynamicTest.dynamicTest(p.getFileName().toString(), () -> check(p)));
    }

    private static void check(Path solution) throws IOException {
        byte[] payload = Files.readAllBytes(solution);
        JsonNode source = JSON.readTree(payload);

        long start = System.nanoTime();
        Model mapped = RmlMappingEngine.load(TestArtefacts.resolve("mappings/msws/fbk-solution.rml.ttl"))
                .map(payload);
        long mapNanos = System.nanoTime() - start;
        OutputInvariants.requireNoBlankNodes(mapped);

        ValidationOutcome outcome = ShapeValidator
                .load(TestArtefacts.resolve("shapes/msws/fbk-solution.shapes.ttl"), TestArtefacts.namespaces())
                .validate(mapped);
        assertThat(outcome.conforms()).as(outcome.summary()).isTrue();

        // Nothing dropped silently: every entity the mapping claims to carry is there.
        int orders = 0;
        for (JsonNode operator : source.get("operator_order_lists")) {
            orders += operator.get("orders").size();
        }
        assertThat(typed(mapped, MSWS + "FillingTask")).as("filling tasks").isEqualTo(orders);
        assertThat(mapped.listSubjectsWithProperty(prop(SWS + "assignedTo")).toList())
                .as("assigned filling tasks").hasSize(orders);
        assertThat(typed(mapped, MSWS + "FillOperator")).isEqualTo(source.get("operator_order_lists").size());
        assertThat(typed(mapped, MSWS + "ReplenishTask")).isEqualTo(source.get("replenishments").size());
        assertThat(typed(mapped, MSWS + "Drawer")).isEqualTo(
                source.at("/drawers/lower_level").size() + source.at("/drawers/upper_level").size());

        byte[] compact = JsonLdSerializer.load(TestArtefacts.resolve("context/ai4work.context.jsonld"), false)
                .serialize(mapped);
        System.out.printf("FBK contract: %s — %d bytes in, %d triples, %d orders, %d bytes compact JSON-LD, "
                        + "map %.0f ms (cold)%n",
                solution.getFileName(), payload.length, mapped.size(), orders, compact.length, mapNanos / 1e6);
    }

    private static int typed(Model model, String classIri) {
        Resource type = ResourceFactory.createResource(classIri);
        return model.listSubjectsWithProperty(RDF.type, type).toList().size();
    }

    private static org.apache.jena.rdf.model.Property prop(String iri) {
        return ResourceFactory.createProperty(iri);
    }
}
