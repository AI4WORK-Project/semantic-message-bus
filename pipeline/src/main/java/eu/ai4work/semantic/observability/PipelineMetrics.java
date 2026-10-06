/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.observability;

import eu.ai4work.semantic.config.ArtefactManifest;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.kafka.KafkaStreamsMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.core.instrument.binder.system.UptimeMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.streams.KafkaStreams;

/**
 * The counters and latencies of spec SEM-01 §8.4: records consumed, mapped,
 * validated, published and dead-lettered per route; mapping and validation
 * latency percentiles (plus serialization, the stage-2 cost the P2 benchmark
 * found dominant — docs/findings.md F5); and the artefact versions in use.
 */
public final class PipelineMetrics {

    private final PrometheusMeterRegistry registry =
            new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);

    public PipelineMetrics(ArtefactManifest manifest, String pipelineVersion) {
        registry.gauge("sembus.build.info",
                Tags.of("ontology_version", manifest.ontologyVersion(),
                        "mappings_version", manifest.mappingsVersion(),
                        "shapes_version", manifest.shapesVersion(),
                        "artefacts_version", manifest.artefactsVersion(),
                        "pipeline_version", pipelineVersion),
                new AtomicInteger(1));
    }

    public void consumed(String routeId) {
        counter("sembus.records.consumed", Tags.of("route", routeId)).increment();
    }

    public void mapped(String routeId) {
        counter("sembus.records.mapped", Tags.of("route", routeId)).increment();
    }

    public void validated(String routeId) {
        counter("sembus.records.validated", Tags.of("route", routeId)).increment();
    }

    public void published(String routeId) {
        counter("sembus.records.published", Tags.of("route", routeId)).increment();
    }

    public void deadLettered(String routeId, String stage) {
        counter("sembus.records.dead.lettered", Tags.of("route", routeId, "stage", stage)).increment();
    }

    public Timer mappingTimer(String routeId) {
        return timer("sembus.mapping.duration", routeId);
    }

    public Timer serializationTimer(String routeId) {
        return timer("sembus.serialization.duration", routeId);
    }

    public Timer validationTimer(String routeId) {
        return timer("sembus.validation.duration", routeId);
    }

    /**
     * JVM health plus Kafka Streams' own client metrics — above all
     * {@code kafka_consumer_fetch_manager_records_lag_max}, the consumer lag
     * that the chart's PrometheusRule alerts on (spec §8.4). Close the
     * returned binder before closing the streams instance.
     */
    public AutoCloseable bindRuntime(KafkaStreams streams) {
        new JvmMemoryMetrics().bindTo(registry);
        new JvmGcMetrics().bindTo(registry);
        new JvmThreadMetrics().bindTo(registry);
        new ProcessorMetrics().bindTo(registry);
        new UptimeMetrics().bindTo(registry);
        KafkaStreamsMetrics streamsMetrics = new KafkaStreamsMetrics(streams);
        streamsMetrics.bindTo(registry);
        return streamsMetrics;
    }

    public String scrape() {
        return registry.scrape();
    }

    public PrometheusMeterRegistry registry() {
        return registry;
    }

    private Counter counter(String name, Tags tags) {
        return Counter.builder(name).tags(tags).register(registry);
    }

    private Timer timer(String name, String routeId) {
        return Timer.builder(name)
                .tag("route", routeId)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);
    }
}
