/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.e2e;

import java.util.Arrays;
import java.util.List;

/**
 * Where the stack under test lives. Supplied by {@code e2e/run-e2e.sh} through
 * environment variables; the defaults match {@code e2e/docker-compose.e2e.yml}.
 */
record E2eEnvironment(String bootstrapServers, List<String> adminUrls, String applicationId,
                      String sourceTopic, String semanticTopic, String deadLetterTopic,
                      String unroutedTopic, String alertTopic) {

    static E2eEnvironment fromEnv() {
        return new E2eEnvironment(
                env("SEMBUS_E2E_BOOTSTRAP", "kafka:9092"),
                Arrays.stream(env("SEMBUS_E2E_ADMIN_URLS", "http://pipeline:8080").split(","))
                        .map(String::trim).filter(s -> !s.isEmpty()).toList(),
                env("SEMBUS_E2E_APPLICATION_ID", "ai4work-semantic-bus"),
                env("SEMBUS_E2E_SOURCE_TOPIC", "mfg.schedule.output"),
                env("SEMBUS_E2E_SEMANTIC_TOPIC", "mfg.schedule.output.semantic"),
                env("SEMBUS_E2E_DEAD_LETTER_TOPIC", "semantic.dead-letter"),
                env("SEMBUS_E2E_UNROUTED_TOPIC", "mfg.unrouted.topic"),
                env("SEMBUS_E2E_ALERT_TOPIC", "mfg.replenishment.alerts"));
    }

    private static String env(String key, String fallback) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? fallback : value.trim();
    }
}
