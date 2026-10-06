/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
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
        RmlMappingEngine mapper = RmlMappingEngine.load(TestArtefacts.resolve("mappings/msws/fbk-solution.rml.ttl"));
        ShapeValidator validator = ShapeValidator.load(
                TestArtefacts.resolve("shapes/msws/fbk-solution.shapes.ttl"), TestArtefacts.namespaces());

        for (long seq : new long[] {0, 1, 7, 49, 364, 365, 123_456_789L}) {
            ValidationOutcome single = validator.validate(mapper.map(BenchmarkPayloadGenerator.singleOrder(seq)));
            assertThat(single.conforms()).as("singleOrder(" + seq + "): " + single.summary()).isTrue();
        }
        for (int orders : new int[] {2, 10, 500}) { // 500 ~ one real FBK day
            ValidationOutcome schedule = validator.validate(mapper.map(BenchmarkPayloadGenerator.schedule(42, orders)));
            assertThat(schedule.conforms()).as("schedule(42, " + orders + "): " + schedule.summary()).isTrue();
        }
    }
}
