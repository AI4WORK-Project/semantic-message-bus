/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.app;

import eu.ai4work.semantic.routing.Route;
import eu.ai4work.semantic.routing.RoutingRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.streams.StreamsConfig;

/**
 * Checks, before the stream threads start, that every topic the enabled routes
 * read from or write to exists.
 *
 * <p>The layer never creates topics: spec §7 requires them to be provisioned
 * deliberately with explicit retention (Q7) and ACLs (Q8). Without this check a
 * missing source topic makes Kafka Streams fail the rebalance, the uncaught
 * exception handler replace the thread, and the cycle repeat indefinitely —
 * while {@code /healthz} keeps reporting a live process. Failing the startup
 * instead turns a provisioning mistake into an obvious deployment failure.
 */
final class TopicVerifier {

    private TopicVerifier() {
    }

    static void verify(RoutingRegistry registry, Properties streamsProperties, Duration timeout) {
        Set<String> required = new TreeSet<>();
        for (Route route : registry.enabledRoutes()) {
            required.addAll(List.of(route.sourceTopic(), route.semanticTopic(), route.deadLetterTopic()));
        }

        Properties adminProps = new Properties();
        adminProps.putAll(streamsProperties);
        // Keep the connection/security settings; drop Streams-only keys the
        // admin client would only warn about.
        for (String key : List.of(StreamsConfig.APPLICATION_ID_CONFIG, StreamsConfig.NUM_STREAM_THREADS_CONFIG,
                StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.STATE_DIR_CONFIG, "auto.offset.reset")) {
            adminProps.remove(key);
        }
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                streamsProperties.get(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG));
        adminProps.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) timeout.toMillis());
        adminProps.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) timeout.toMillis());

        Set<String> missing = new TreeSet<>();
        try (Admin admin = Admin.create(adminProps)) {
            Map<String, KafkaFuture<TopicDescription>> futures =
                    admin.describeTopics(required).topicNameValues();
            for (Map.Entry<String, KafkaFuture<TopicDescription>> entry : futures.entrySet()) {
                try {
                    entry.getValue().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
                } catch (ExecutionException e) {
                    if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                        missing.add(entry.getKey());
                    } else {
                        throw new IllegalStateException("Cannot describe topic '" + entry.getKey() + "': "
                                + e.getCause(), e.getCause());
                    }
                }
            }
        } catch (TimeoutException e) {
            throw new IllegalStateException("Kafka did not answer within " + timeout
                    + " while verifying topics " + required + " (bootstrap "
                    + streamsProperties.get(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG) + ")", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while verifying topics", e);
        }

        if (!missing.isEmpty()) {
            throw new IllegalStateException("Topics required by the routing registry do not exist: " + missing
                    + ". The semantic layer never creates topics (spec §7: explicit retention and ACLs) — "
                    + "provision them, or set SEMBUS_VERIFY_TOPICS=false to skip this check.");
        }
    }
}
