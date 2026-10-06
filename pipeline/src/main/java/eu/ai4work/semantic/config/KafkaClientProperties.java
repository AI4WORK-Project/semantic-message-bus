/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.config;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

/**
 * Escape hatch for Kafka client settings this application has no opinion
 * about — security (mTLS, SASL), broker-side tuning, anything not already
 * exposed as a named {@code SEMBUS_*} variable in {@link PipelineConfig}.
 * Production Kafka clusters almost always require one of these, and giving
 * this application a fixed set of "supported" security flags would just
 * reproduce the Kafka client's own property list one name at a time, badly.
 *
 * <p>Two sources, applied in increasing precedence so a secret-mounted file
 * can hold the bulk of the configuration and one environment variable can
 * still override a single value without editing the mounted file:
 * <ol>
 *   <li>a Java properties file named by {@code SEMBUS_KAFKA_PROPERTIES_FILE},
 *       if set — typically mounted from a Kubernetes {@code Secret};</li>
 *   <li>environment variables prefixed {@code SEMBUS_KAFKA_}, mapped to a
 *       Kafka property name by stripping the prefix, lower-casing, and
 *       turning {@code _} into {@code .} — e.g.
 *       {@code SEMBUS_KAFKA_SECURITY_PROTOCOL=SASL_SSL} becomes
 *       {@code security.protocol=SASL_SSL}.</li>
 * </ol>
 * Both are entirely optional; a cluster that needs no client-side security
 * configuration (PLAINTEXT, as in the local dev stack) needs neither, and
 * every property named this way is passed to the Kafka Streams client
 * as-is — this class does not validate or interpret any of them.
 */
public final class KafkaClientProperties {

    private static final String PROPERTIES_FILE_ENV = PipelineConfig.ENV_PREFIX + "KAFKA_PROPERTIES_FILE";
    private static final String ENV_PREFIX = PipelineConfig.ENV_PREFIX + "KAFKA_";

    private KafkaClientProperties() {
    }

    public static Properties fromEnv(Map<String, String> env) {
        Properties props = new Properties();

        String propertiesFile = env.get(PROPERTIES_FILE_ENV);
        if (propertiesFile != null && !propertiesFile.isBlank()) {
            loadFile(Path.of(propertiesFile.trim()), props);
        }

        // A sorted pass, not iteration order over the (unordered) env map: a
        // misconfiguration should be reproducible by reading the logs back,
        // not dependent on how the JVM happened to enumerate the environment.
        new TreeMap<>(env).forEach((key, value) -> {
            if (key.startsWith(ENV_PREFIX) && !key.equals(PROPERTIES_FILE_ENV)
                    && value != null && !value.isBlank()) {
                String property = key.substring(ENV_PREFIX.length())
                        .toLowerCase(Locale.ROOT)
                        .replace('_', '.');
                props.setProperty(property, value.trim());
            }
        });

        return props;
    }

    private static void loadFile(Path file, Properties target) {
        if (!Files.isRegularFile(file)) {
            throw new IllegalStateException(
                    PROPERTIES_FILE_ENV + " points at a file that does not exist: " + file);
        }
        try (InputStream in = Files.newInputStream(file)) {
            target.load(in);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read Kafka client properties file " + file, e);
        }
    }
}
