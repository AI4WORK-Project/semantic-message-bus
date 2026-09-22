package eu.ai4work.semantic.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import eu.ai4work.semantic.mapping.RmlMappingEngine;
import eu.ai4work.semantic.support.TestArtefacts;
import eu.ai4work.semantic.validation.ShapeValidator;
import eu.ai4work.semantic.validation.ValidationOutcome;
import org.junit.jupiter.api.Test;

/**
 * The synthetic events used by the benchmark, the E2E partitioning test and
 * the E2E load/rolling-upgrade scenario must be conformant — otherwise the
 * benchmark times the dead-letter path and the load test measures nothing.
 */
class BenchmarkPayloadGeneratorTest {

    @Test
    void generatedEventsConformToTheManufacturingShapes() {
        RmlMappingEngine mapper = RmlMappingEngine.load(TestArtefacts.resolve("mappings/msws/schedule.rml.ttl"));
        ShapeValidator validator = ShapeValidator.load(
                TestArtefacts.resolve("shapes/msws/schedule.shapes.ttl"), TestArtefacts.namespaces());

        for (long seq : new long[] {0, 1, 7, 49, 364, 365, 123_456_789L}) {
            ValidationOutcome single = validator.validate(mapper.map(BenchmarkPayloadGenerator.singleOrder(seq)));
            assertThat(single.conforms()).as("singleOrder(" + seq + "): " + single.summary()).isTrue();
        }
        ValidationOutcome batch = validator.validate(mapper.map(BenchmarkPayloadGenerator.batch(42, 10)));
        assertThat(batch.conforms()).as("batch(42, 10): " + batch.summary()).isTrue();
    }
}
