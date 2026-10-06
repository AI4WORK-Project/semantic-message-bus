/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.topology;

import eu.ai4work.semantic.config.ArtefactManifest;
import eu.ai4work.semantic.observability.PipelineMetrics;
import eu.ai4work.semantic.routing.Route;
import eu.ai4work.semantic.routing.RoutingRegistry;
import java.util.List;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Wires the topology of spec SEM-01 §4.1: one branch per enabled route,
 * subscribed only to the topics the routing registry declares (S14).
 *
 * <p>Two properties matter here:
 * <ul>
 *   <li><b>Fail at deployment, not at partition assignment (S10, §5.2).</b>
 *       {@link #build} loads every route's artefacts once, eagerly, before a
 *       single record is consumed. A malformed mapping, shape or context makes
 *       the process refuse to start; discovered lazily inside a stream task it
 *       would instead crash the stream thread on every (re)assignment.</li>
 *   <li><b>No engine shared between threads.</b> Each processor instance (one
 *       per stream task) loads its own {@link RouteArtefacts}; a task is only
 *       ever driven by one thread, so the engines never see concurrent calls.</li>
 * </ul>
 */
public final class SemanticTopologyBuilder {

    private static final Logger LOG = LoggerFactory.getLogger(SemanticTopologyBuilder.class);

    private final ArtefactManifest manifest;
    private final PipelineMetrics metrics;
    private final String pipelineVersion;
    private final boolean prettyJsonLd;
    private final int maxRecordBytes;

    public SemanticTopologyBuilder(ArtefactManifest manifest, PipelineMetrics metrics,
                                   String pipelineVersion, boolean prettyJsonLd) {
        this(manifest, metrics, pipelineVersion, prettyJsonLd, 1_000_000);
    }

    public SemanticTopologyBuilder(ArtefactManifest manifest, PipelineMetrics metrics,
                                   String pipelineVersion, boolean prettyJsonLd, int maxRecordBytes) {
        this.manifest = manifest;
        this.metrics = metrics;
        this.pipelineVersion = pipelineVersion;
        this.prettyJsonLd = prettyJsonLd;
        this.maxRecordBytes = maxRecordBytes;
    }

    public Topology build(RoutingRegistry registry) {
        List<Route> enabled = registry.enabledRoutes();
        if (enabled.isEmpty()) {
            throw new IllegalStateException("Routing registry declares no enabled routes; "
                    + "nothing for the pipeline to do");
        }

        StreamsBuilder builder = new StreamsBuilder();
        for (Route route : enabled) {
            RouteArtefacts probe = load(route);
            LOG.info("Route artefacts loaded: id={} triplesMaps={} shapes={}",
                    route.id(), probe.mapper().triplesMapCount(), probe.validator().shapeCount());
            wireRoute(builder, route);
            LOG.info("Route wired: id={} source={} semantic={} deadLetter={}",
                    route.id(), route.sourceTopic(), route.semanticTopic(), route.deadLetterTopic());
        }
        return builder.build();
    }

    /** Package-private so tests can check that every processor gets its own engines. */
    ProcessorSupplier<byte[], byte[], byte[], ProcessedRecord> processorSupplier(Route route) {
        return () -> new SemanticProcessor(route, () -> load(route), manifest, metrics, pipelineVersion,
                maxRecordBytes);
    }

    private RouteArtefacts load(Route route) {
        try {
            return RouteArtefacts.load(route, prettyJsonLd, manifest.namespaces());
        } catch (RuntimeException e) {
            throw new IllegalStateException("Route '" + route.id() + "': cannot load artefacts — "
                    + e.getMessage(), e);
        }
    }

    private void wireRoute(StreamsBuilder builder, Route route) {
        String prefix = "route-" + route.id() + "-";
        KStream<byte[], byte[]> source = builder.stream(route.sourceTopic(),
                Consumed.with(Serdes.ByteArray(), Serdes.ByteArray()).withName(prefix + "ingest"));

        KStream<byte[], ProcessedRecord> processed =
                source.process(processorSupplier(route), Named.as(prefix + "map-validate"));

        processed.split(Named.as(prefix + "branch-"))
                .branch((key, value) -> value.conformant(),
                        Branched.withConsumer(branch -> branch
                                .mapValues(ProcessedRecord::value, Named.as(prefix + "semantic-value"))
                                .to(route.semanticTopic(), Produced.with(Serdes.ByteArray(), Serdes.ByteArray())
                                        .withName(prefix + "publish")), "semantic"))
                .defaultBranch(Branched.withConsumer(branch -> branch
                        .mapValues(ProcessedRecord::value, Named.as(prefix + "dead-letter-value"))
                        .to(route.deadLetterTopic(), Produced.with(Serdes.ByteArray(), Serdes.ByteArray())
                                .withName(prefix + "quarantine")), "dead-letter"));
    }
}
