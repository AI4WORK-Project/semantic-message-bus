package eu.ai4work.semantic.topology;

import eu.ai4work.semantic.config.ArtefactManifest;
import eu.ai4work.semantic.observability.PipelineMetrics;
import eu.ai4work.semantic.routing.Route;
import eu.ai4work.semantic.routing.RoutingRegistry;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Wires the topology of spec SEM-01 §4.1: one branch per enabled route,
 * subscribed only to the topics the routing registry declares (S14).
 *
 * <p>Each route gets its own {@link SemanticProcessor} instance, backed by its
 * own artefacts loaded once at startup (S10) — no artefact is shared across
 * routes, and none is reloaded while the topology runs.
 */
public final class SemanticTopologyBuilder {

    private static final Logger LOG = LoggerFactory.getLogger(SemanticTopologyBuilder.class);

    private final ArtefactManifest manifest;
    private final PipelineMetrics metrics;
    private final String pipelineVersion;
    private final boolean prettyJsonLd;

    public SemanticTopologyBuilder(ArtefactManifest manifest, PipelineMetrics metrics,
                                   String pipelineVersion, boolean prettyJsonLd) {
        this.manifest = manifest;
        this.metrics = metrics;
        this.pipelineVersion = pipelineVersion;
        this.prettyJsonLd = prettyJsonLd;
    }

    public Topology build(RoutingRegistry registry) {
        List<Route> enabled = registry.enabledRoutes();
        if (enabled.isEmpty()) {
            throw new IllegalStateException("Routing registry declares no enabled routes; "
                    + "nothing for the pipeline to do");
        }

        StreamsBuilder builder = new StreamsBuilder();
        for (Route route : enabled) {
            wireRoute(builder, route);
            LOG.info("Route wired: id={} source={} semantic={} deadLetter={}",
                    route.id(), route.sourceTopic(), route.semanticTopic(), route.deadLetterTopic());
        }
        return builder.build();
    }

    private void wireRoute(StreamsBuilder builder, Route route) {
        // Artefacts are loaded once per route, lazily on first use by the
        // processor that owns them (one instance per stream thread/task),
        // never shared and never reloaded (S10).
        AtomicReference<RouteArtefacts> holder = new AtomicReference<>();
        ProcessorSupplier<byte[], byte[], byte[], ProcessedRecord> supplier = () ->
                new SemanticProcessor(route,
                        () -> holder.updateAndGet(existing -> existing != null
                                ? existing
                                : RouteArtefacts.load(route, prettyJsonLd)),
                        manifest, metrics, pipelineVersion);

        KStream<byte[], byte[]> source = builder.stream(route.sourceTopic(),
                Consumed.with(Serdes.ByteArray(), Serdes.ByteArray()));

        KStream<byte[], ProcessedRecord> processed = source.process(supplier);

        processed.split()
                .branch((key, value) -> value.conformant(),
                        Branched.withConsumer(branch -> branch
                                .mapValues(ProcessedRecord::value)
                                .to(route.semanticTopic(), Produced.with(Serdes.ByteArray(), Serdes.ByteArray()))))
                .defaultBranch(Branched.withConsumer(branch -> branch
                        .mapValues(ProcessedRecord::value)
                        .to(route.deadLetterTopic(), Produced.with(Serdes.ByteArray(), Serdes.ByteArray()))));
    }
}
