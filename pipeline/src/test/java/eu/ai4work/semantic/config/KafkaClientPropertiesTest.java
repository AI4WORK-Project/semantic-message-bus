/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The escape hatch that lets an operator configure Kafka client security
 * (mTLS/SASL) and other tuning without this application knowing about any
 * specific mechanism (spec §9; production deployment).
 */
class KafkaClientPropertiesTest {

    @Test
    void noConfigurationYieldsNoProperties() {
        Properties props = KafkaClientProperties.fromEnv(Map.of());
        assertThat(props).isEmpty();
    }

    @Test
    void envVarsMapToDottedKafkaPropertyNames() {
        Map<String, String> env = Map.of(
                "SEMBUS_KAFKA_SECURITY_PROTOCOL", "SASL_SSL",
                "SEMBUS_KAFKA_SASL_MECHANISM", "SCRAM-SHA-512",
                "SEMBUS_KAFKA_SSL_TRUSTSTORE_LOCATION", "/config/truststore.jks",
                "SEMBUS_BOOTSTRAP_SERVERS", "should-be-ignored:9092", // wrong prefix
                "UNRELATED_VAR", "ignored");

        Properties props = KafkaClientProperties.fromEnv(env);

        assertThat(props).containsExactlyInAnyOrderEntriesOf(Map.of(
                "security.protocol", "SASL_SSL",
                "sasl.mechanism", "SCRAM-SHA-512",
                "ssl.truststore.location", "/config/truststore.jks"));
    }

    @Test
    void blankEnvValuesAreIgnored() {
        Map<String, String> env = new LinkedHashMap<>();
        env.put("SEMBUS_KAFKA_SECURITY_PROTOCOL", "  ");
        Properties props = KafkaClientProperties.fromEnv(env);
        assertThat(props).isEmpty();
    }

    @Test
    void loadsAPropertiesFileWhenPointedAtOne(@TempDir Path tempDir) throws IOException {
        Path file = tempDir.resolve("kafka.properties");
        Files.writeString(file, "security.protocol=SASL_SSL\nsasl.mechanism=PLAIN\n");

        Properties props = KafkaClientProperties.fromEnv(Map.of(
                "SEMBUS_KAFKA_PROPERTIES_FILE", file.toString()));

        assertThat(props).containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "PLAIN");
    }

    @Test
    void anIndividualEnvVarOverridesTheSameKeyFromTheFile(@TempDir Path tempDir) throws IOException {
        Path file = tempDir.resolve("kafka.properties");
        Files.writeString(file, "sasl.mechanism=PLAIN\n");

        Properties props = KafkaClientProperties.fromEnv(Map.of(
                "SEMBUS_KAFKA_PROPERTIES_FILE", file.toString(),
                "SEMBUS_KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"));

        assertThat(props).containsEntry("sasl.mechanism", "SCRAM-SHA-512");
    }

    @Test
    void aMissingPropertiesFileFailsLoudly() {
        assertThatThrownBy(() -> KafkaClientProperties.fromEnv(Map.of(
                "SEMBUS_KAFKA_PROPERTIES_FILE", "/does/not/exist.properties")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("does not exist");
    }
}
