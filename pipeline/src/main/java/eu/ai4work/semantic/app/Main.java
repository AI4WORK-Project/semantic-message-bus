/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.app;

import eu.ai4work.semantic.config.ArtefactConsistency;
import eu.ai4work.semantic.config.ArtefactManifest;
import eu.ai4work.semantic.config.KafkaClientProperties;
import eu.ai4work.semantic.config.PipelineConfig;
import eu.ai4work.semantic.observability.AdminServer;
import eu.ai4work.semantic.observability.PipelineMetrics;
import eu.ai4work.semantic.routing.RoutingRegistry;
import eu.ai4work.semantic.topology.SemanticTopologyBuilder;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point of the AI4Work semantic enrichment pipeline (SEM-01).
 *
 * <p>Boot sequence follows the P0 exit criterion of §10: load the pinned
 * artefacts (routing registry, manifest), build the topology from them, start
 * Kafka Streams, and serve {@code /artefacts} so the running application can
 * state its own versions and routes.
 */
public final class Main {

    private static final Logger LOG = LoggerFactory.getLogger(Main.class);

    private Main() {
    }

    public static void main(String[] args) throws Exception {
        PipelineConfig config = PipelineConfig.fromEnv(System.getenv());
        LOG.info("Starting AI4Work semantic bus pipeline version={} artefactsDir={}",
                config.pipelineVersion(), config.artefactsDir());

        ArtefactManifest manifest = ArtefactManifest.load(config.artefactsDir());
        RoutingRegistry registry = RoutingRegistry.load(config.artefactsDir(),
                PipelineConfig.enableRoutes(System.getenv()));
        LOG.info("Loaded artefact manifest: ontology={} mappings={} shapes={} ({} route(s), {} enabled)",
                manifest.ontologyVersion(), manifest.mappingsVersion(), manifest.shapesVersion(),
                registry.routes().size(), registry.enabledRoutes().size());

        // S10/S13: the pinned artefact set must be internally consistent before
        // anything is deployed against it — refuse to start otherwise.
        ArtefactConsistency.Report consistency =
                ArtefactConsistency.verify(config.artefactsDir(), manifest, registry);
        LOG.info("Artefact consistency verified: {} ontology file(s), {} declared term(s), "
                        + "{} term(s) referenced by mappings/shapes",
                consistency.ontologyFiles(), consistency.declaredTerms(), consistency.checkedTerms());

        PipelineMetrics metrics = new PipelineMetrics(manifest, config.pipelineVersion());
        SemanticTopologyBuilder topologyBuilder = new SemanticTopologyBuilder(
                manifest, metrics, config.pipelineVersion(), config.prettyJsonLd(), config.maxRecordBytes());
        Topology topology = topologyBuilder.build(registry);
        LOG.info("Topology:\n{}", topology.describe());

        Properties streamsProperties = streamsProperties(config);
        // Security (mTLS/SASL) and any other client tuning the operator needs
        // is layered on top here, not hard-coded as named SEMBUS_* variables —
        // see KafkaClientProperties. Takes precedence over the base properties
        // above, so e.g. SEMBUS_KAFKA_BOOTSTRAP_SERVERS can override
        // SEMBUS_BOOTSTRAP_SERVERS if an operator ever needs that escape hatch.
        streamsProperties.putAll(KafkaClientProperties.fromEnv(System.getenv()));

        if (config.verifyTopics()) {
            TopicVerifier.verify(registry, streamsProperties,
                    Duration.ofSeconds(config.topicVerifyTimeoutSeconds()));
            LOG.info("All topics required by the enabled routes exist");
        }

        KafkaStreams streams = new KafkaStreams(topology, streamsProperties);
        streams.setUncaughtExceptionHandler(throwable -> {
            LOG.error("Uncaught Kafka Streams exception; replacing the thread and continuing", throwable);
            // A crash here must not take the whole application down: the design's
            // failure story (spec §8.2) is multi-instance availability with the
            // source topics as the buffer, not a restart of the whole process.
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
        });

        AutoCloseable runtimeMetrics = metrics.bindRuntime(streams);
        try (AdminServer admin = new AdminServer(config.adminPort(), metrics, manifest, registry,
                config.pipelineVersion(), streams::state)) {
            admin.start();
            LOG.info("Admin server listening on port {}", admin.port());

            CountDownLatch shutdownLatch = new CountDownLatch(1);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                LOG.info("Shutdown requested, closing Kafka Streams");
                try {
                    runtimeMetrics.close();
                } catch (Exception e) {
                    LOG.warn("Could not unbind Kafka Streams metrics", e);
                }
                streams.close(Duration.ofSeconds(30));
                shutdownLatch.countDown();
            }, "shutdown-hook"));

            streams.start();
            shutdownLatch.await();
        }
    }

    private static Properties streamsProperties(PipelineConfig config) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, config.applicationId());
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(StreamsConfig.STATE_DIR_CONFIG, config.stateDir());
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, config.streamThreads());
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, config.processingGuarantee());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, config.autoOffsetReset());
        // The processor dead-letters any output above maxRecordBytes, so the
        // producer must accept at least that much plus headers and batch
        // overhead; never below Kafka's own default. The topic's
        // max.message.bytes on the broker must be raised to match (PRODUCTION.md).
        props.put(StreamsConfig.producerPrefix(ProducerConfig.MAX_REQUEST_SIZE_CONFIG),
                Math.max(1_048_576, config.maxRecordBytes() + 65_536));
        return props;
    }
}
