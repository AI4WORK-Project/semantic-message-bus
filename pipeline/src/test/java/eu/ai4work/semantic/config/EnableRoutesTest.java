/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;

/** SEMBUS_ENABLE_ROUTES lets a deployment switch on shipped routes without editing artefacts. */
class EnableRoutesTest {

    @Test
    void readsACommaSeparatedListOfRouteIds() {
        assertThat(PipelineConfig.enableRoutes(Map.of("SEMBUS_ENABLE_ROUTES", " agriculture-box-transport , other ")))
                .containsExactlyInAnyOrder("agriculture-box-transport", "other");
    }

    @Test
    void isEmptyWhenUnsetOrBlank() {
        assertThat(PipelineConfig.enableRoutes(Map.of())).isEmpty();
        assertThat(PipelineConfig.enableRoutes(Map.of("SEMBUS_ENABLE_ROUTES", " , "))).isEmpty();
    }
}
