/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.config;

import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;

/**
 * Runtime configuration, supplied through environment variables / ConfigMaps
 * (spec SEM-01 §7). Semantic artefacts are <em>not</em> configured here: they
 * are read from {@link #artefactsDir()}, which is baked into the image or
 * mounted from a versioned ConfigMap, and pinned per release (S10).
 */
public record PipelineConfig(
        String applicationId,
        String bootstrapServers,
        Path artefactsDir,
        String pipelineVersion,
        int adminPort,
        int streamThreads,
        String processingGuarantee,
        String autoOffsetReset,
        String stateDir,
        boolean prettyJsonLd,
        boolean verifyTopics,
        int topicVerifyTimeoutSeconds,
        int maxRecordBytes) {

    public static final String ENV_PREFIX = "SEMBUS_";

    public static PipelineConfig fromEnv(Map<String, String> env) {
        return new PipelineConfig(
                get(env, "APPLICATION_ID", "ai4work-semantic-bus"),
                get(env, "BOOTSTRAP_SERVERS", "localhost:9092"),
                Path.of(get(env, "ARTEFACTS_DIR", "/artefacts")),
                get(env, "PIPELINE_VERSION", Optional.ofNullable(
                        PipelineConfig.class.getPackage().getImplementationVersion()).orElse("dev")),
                Integer.parseInt(get(env, "ADMIN_PORT", "8080")),
                Integer.parseInt(get(env, "STREAM_THREADS", "1")),
                // At-least-once is sufficient by design (S7/§8.3): mapping is
                // deterministic and IRIs are content-derived, so duplicates
                // converge on the same individuals instead of accumulating.
                get(env, "PROCESSING_GUARANTEE", "at_least_once"),
                get(env, "AUTO_OFFSET_RESET", "latest"),
                get(env, "STATE_DIR", "/tmp/kafka-streams"),
                Boolean.parseBoolean(get(env, "JSONLD_PRETTY", "true")),
                // The layer never creates topics (spec §7); see TopicVerifier.
                Boolean.parseBoolean(get(env, "VERIFY_TOPICS", "true")),
                Integer.parseInt(get(env, "TOPIC_VERIFY_TIMEOUT_SECONDS", "30")),
                // Just under Kafka's 1 MiB default (producer max.request.size,
                // topic max.message.bytes), leaving room for headers. Raise it
                // together with those Kafka settings, never alone.
                Integer.parseInt(get(env, "MAX_RECORD_BYTES", "1000000")));
    }

    /** SEMBUS_ENABLE_ROUTES: comma-separated ids of shipped routes to switch on at this deployment. */
    public static java.util.Set<String> enableRoutes(Map<String, String> env) {
        return java.util.Arrays.stream(get(env, "ENABLE_ROUTES", "").split(","))
                .map(String::trim).filter(id -> !id.isEmpty())
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    private static String get(Map<String, String> env, String key, String fallback) {
        String value = env.get(ENV_PREFIX + key);
        return value == null || value.isBlank() ? fallback : value.trim();
    }
}
