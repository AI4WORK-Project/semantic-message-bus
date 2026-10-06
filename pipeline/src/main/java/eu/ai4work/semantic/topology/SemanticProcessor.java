/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.topology;

import eu.ai4work.semantic.config.ArtefactManifest;
import eu.ai4work.semantic.mapping.OutputInvariants;
import eu.ai4work.semantic.model.DeadLetterEnvelope;
import eu.ai4work.semantic.model.FailureStage;
import eu.ai4work.semantic.model.SemanticHeaders;
import eu.ai4work.semantic.observability.PipelineMetrics;
import eu.ai4work.semantic.routing.Route;
import eu.ai4work.semantic.validation.ValidationOutcome;
import io.micrometer.core.instrument.Timer;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.jena.rdf.model.Model;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stages 2–4 for one route (spec SEM-01 §4.1):
 *
 * <ol start="2">
 *   <li><b>Map</b> — "transform the record into a JSON-LD document by applying
 *       the RML mapping": RML execution, the no-blank-node invariant (S7), and
 *       JSON-LD serialization (S6). A failure anywhere here is a
 *       {@code mapping}-stage failure.</li>
 *   <li><b>Validate</b> — SHACL shapes plus the output contract (§4.3, S8),
 *       run on the graph the JSON-LD document serializes. A failure here is a
 *       {@code validation}-stage failure; the mapped JSON-LD is always attached
 *       to the dead-letter record, because mapping succeeded.</li>
 *   <li><b>Publish / quarantine</b>.</li>
 * </ol>
 *
 * <p>Stateless and deterministic per record (§4.1): nothing depends on any
 * other record, on wall-clock time, or on accumulated state. No record may
 * kill the stream thread — a data or artefact problem is quarantined with an
 * explanation (S9) and processing carries on.
 */
final class SemanticProcessor implements Processor<byte[], byte[], byte[], ProcessedRecord> {

    private static final Logger LOG = LoggerFactory.getLogger(SemanticProcessor.class);
    private static final String RESERVED_HEADER_PREFIX = "ai4work.";

    private final Route route;
    private final Supplier<RouteArtefacts> artefactsSupplier;
    private final ArtefactManifest manifest;
    private final PipelineMetrics metrics;
    private final String pipelineVersion;
    private final int maxRecordBytes;

    private RouteArtefacts artefacts;
    private ProcessorContext<byte[], ProcessedRecord> context;
    private Timer mappingTimer;
    private Timer serializationTimer;
    private Timer validationTimer;

    SemanticProcessor(Route route,
                      Supplier<RouteArtefacts> artefactsSupplier,
                      ArtefactManifest manifest,
                      PipelineMetrics metrics,
                      String pipelineVersion,
                      int maxRecordBytes) {
        this.route = route;
        this.maxRecordBytes = maxRecordBytes;
        this.artefactsSupplier = artefactsSupplier;
        this.manifest = manifest;
        this.metrics = metrics;
        this.pipelineVersion = pipelineVersion;
    }

    @Override
    public void init(ProcessorContext<byte[], ProcessedRecord> context) {
        this.context = context;
        this.artefacts = artefactsSupplier.get();
        this.mappingTimer = metrics.mappingTimer(route.id());
        this.serializationTimer = metrics.serializationTimer(route.id());
        this.validationTimer = metrics.validationTimer(route.id());
    }

    /** Package-private: lets tests confirm each processor owns its engines. */
    RouteArtefacts artefacts() {
        return artefacts;
    }

    @Override
    public void process(Record<byte[], byte[]> record) {
        metrics.consumed(route.id());
        RecordMetadata metadata = context.recordMetadata().orElse(null);
        String sourceTopic = metadata != null ? metadata.topic() : route.sourceTopic();
        int partition = metadata != null ? metadata.partition() : -1;
        long offset = metadata != null ? metadata.offset() : -1L;

        // Stage 2 — Map: record -> ontology-typed graph -> JSON-LD document.
        Model mapped;
        byte[] jsonLd;
        try {
            long start = System.nanoTime();
            mapped = artefacts.mapper().map(record.value());
            OutputInvariants.requireNoBlankNodes(mapped);
            mappingTimer.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);

            start = System.nanoTime();
            jsonLd = artefacts.serializer().serialize(mapped);
            serializationTimer.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        } catch (RuntimeException e) {
            forwardDeadLetter(record, sourceTopic, partition, offset,
                    FailureStage.MAPPING, reasonOf(e), null, null);
            return;
        }
        if (jsonLd.length > maxRecordBytes) {
            // Publishing it would make the producer reject the record and fail
            // the stream task on this same input indefinitely; quarantine it.
            forwardDeadLetter(record, sourceTopic, partition, offset, FailureStage.MAPPING,
                    "The JSON-LD document is " + jsonLd.length + " bytes, above the maximum record size of "
                            + maxRecordBytes + " (SEMBUS_MAX_RECORD_BYTES). Use compact JSON-LD "
                            + "(SEMBUS_JSONLD_PRETTY=false) or raise the limit together with the topic's "
                            + "max.message.bytes and the producer's max.request.size.",
                    null, null);
            return;
        }
        metrics.mapped(route.id());

        // Stage 3 — Validate: shapes + output contract.
        ValidationOutcome outcome;
        try {
            long start = System.nanoTime();
            outcome = artefacts.validator().validate(mapped);
            validationTimer.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        } catch (RuntimeException e) {
            forwardDeadLetter(record, sourceTopic, partition, offset,
                    FailureStage.VALIDATION, "Validation could not run: " + reasonOf(e), jsonLd, null);
            return;
        }
        metrics.validated(route.id());

        // Stage 4 — Publish / quarantine.
        if (outcome.conforms()) {
            Headers headers = baseHeaders(record.headers(), sourceTopic, partition, offset);
            context.forward(new Record<>(record.key(), ProcessedRecord.semantic(jsonLd),
                    record.timestamp(), headers));
            metrics.published(route.id());
        } else {
            forwardDeadLetter(record, sourceTopic, partition, offset,
                    FailureStage.VALIDATION, outcome.summary(), jsonLd, outcome.reportTurtle());
        }
    }

    private void forwardDeadLetter(Record<byte[], byte[]> record,
                                   String sourceTopic, int partition, long offset,
                                   FailureStage stage, String reason,
                                   byte[] mappedJsonLd, String reportTurtle) {
        byte[] envelope = DeadLetterEnvelope.build(
                route.id(), sourceTopic, partition, offset, stage, reason,
                record.value(), mappedJsonLd, reportTurtle,
                manifest.ontologyVersion(), manifest.mappingsVersion(),
                manifest.shapesVersion(), pipelineVersion, maxRecordBytes);

        Headers headers = baseHeaders(record.headers(), sourceTopic, partition, offset);
        headers.add(SemanticHeaders.FAILURE_STAGE, bytes(stage.wireName()));
        headers.add(SemanticHeaders.FAILURE_REASON, bytes(truncate(reason)));

        context.forward(new Record<>(record.key(), ProcessedRecord.deadLetter(envelope),
                record.timestamp(), headers));
        metrics.deadLettered(route.id(), stage.wireName());
        LOG.warn("Record quarantined: route={} stage={} source={}-{}@{} reason={}",
                route.id(), stage.wireName(), sourceTopic, partition, offset, truncate(reason));
    }

    /**
     * §4.3: provenance and artefact versions on every record the layer produces.
     *
     * <p>The producer's own headers are carried through untouched (S14) — except
     * anything in the reserved {@code ai4work.*} namespace. Those describe how
     * <em>this</em> record was produced; an inherited copy (e.g. from a
     * dead-letter record re-published with its headers during a replay) would
     * otherwise sit next to ours and give consumers two contradictory versions.
     */
    private Headers baseHeaders(Headers inherited, String sourceTopic, int partition, long offset) {
        Headers headers = new RecordHeaders();
        for (Header header : inherited) {
            if (!header.key().startsWith(RESERVED_HEADER_PREFIX)) {
                headers.add(header);
            }
        }
        headers.add(SemanticHeaders.ROUTE_ID, bytes(route.id()));
        headers.add(SemanticHeaders.ONTOLOGY_VERSION, bytes(manifest.ontologyVersion()));
        headers.add(SemanticHeaders.MAPPING_VERSION, bytes(manifest.mappingsVersion()));
        headers.add(SemanticHeaders.SHAPES_VERSION, bytes(manifest.shapesVersion()));
        headers.add(SemanticHeaders.PIPELINE_VERSION, bytes(pipelineVersion));
        headers.add(SemanticHeaders.SOURCE_TOPIC, bytes(sourceTopic));
        headers.add(SemanticHeaders.SOURCE_PARTITION, bytes(Integer.toString(partition)));
        headers.add(SemanticHeaders.SOURCE_OFFSET, bytes(Long.toString(offset)));
        return headers;
    }

    private static String reasonOf(Throwable t) {
        String message = t.getMessage();
        return message == null || message.isBlank()
                ? t.getClass().getSimpleName()
                : message;
    }

    private static String truncate(String reason) {
        return Optional.ofNullable(reason)
                .map(value -> value.length() <= 512 ? value : value.substring(0, 509) + "...")
                .orElse("unknown");
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
