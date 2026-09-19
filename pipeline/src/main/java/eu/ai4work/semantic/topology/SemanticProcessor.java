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
import java.util.function.Supplier;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.apache.jena.rdf.model.Model;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stages 2–4 for one route: map, validate, then publish or quarantine
 * (spec SEM-01 §4.1).
 *
 * <p>Stateless and deterministic per record (§4.1), which is what allows
 * horizontal scaling by partition and makes replay trivial: nothing here
 * depends on any other record, on wall-clock time, or on accumulated state.
 *
 * <p>No record may kill the thread. A failure in mapping or validation is a
 * data or artefact problem, and the design's answer to both is the same:
 * quarantine the record with an explanation (S9) and carry on.
 */
final class SemanticProcessor implements Processor<byte[], byte[], byte[], ProcessedRecord> {

    private static final Logger LOG = LoggerFactory.getLogger(SemanticProcessor.class);

    private final Route route;
    private final Supplier<RouteArtefacts> artefactsSupplier;
    private final ArtefactManifest manifest;
    private final PipelineMetrics metrics;
    private final String pipelineVersion;

    private RouteArtefacts artefacts;
    private ProcessorContext<byte[], ProcessedRecord> context;
    private Timer mappingTimer;
    private Timer validationTimer;

    SemanticProcessor(Route route,
                      Supplier<RouteArtefacts> artefactsSupplier,
                      ArtefactManifest manifest,
                      PipelineMetrics metrics,
                      String pipelineVersion) {
        this.route = route;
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
        this.validationTimer = metrics.validationTimer(route.id());
    }

    @Override
    public void process(Record<byte[], byte[]> record) {
        metrics.consumed(route.id());
        RecordMetadata metadata = context.recordMetadata().orElse(null);
        String sourceTopic = metadata != null ? metadata.topic() : route.sourceTopic();
        int partition = metadata != null ? metadata.partition() : -1;
        long offset = metadata != null ? metadata.offset() : -1L;

        byte[] mappedJsonLd = null;
        Model mapped;
        try {
            long start = System.nanoTime();
            mapped = artefacts.mapper().map(record.value());
            OutputInvariants.requireNoBlankNodes(mapped);
            mappingTimer.record(System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
        } catch (RuntimeException e) {
            forwardDeadLetter(record, sourceTopic, partition, offset,
                    FailureStage.MAPPING, reasonOf(e), null, null);
            return;
        }

        ValidationOutcome outcome;
        try {
            long start = System.nanoTime();
            outcome = artefacts.validator().validate(mapped);
            validationTimer.record(System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
            mappedJsonLd = artefacts.serializer().serialize(mapped);
        } catch (RuntimeException e) {
            // Validation or serialization itself broke: quarantine rather than
            // lose the record, and keep whatever was produced so far.
            forwardDeadLetter(record, sourceTopic, partition, offset,
                    FailureStage.VALIDATION, reasonOf(e), mappedJsonLd, null);
            return;
        }

        if (outcome.conforms()) {
            Headers headers = baseHeaders(record.headers(), sourceTopic, partition, offset);
            context.forward(new Record<>(record.key(), ProcessedRecord.semantic(mappedJsonLd),
                    record.timestamp(), headers));
            metrics.published(route.id());
        } else {
            forwardDeadLetter(record, sourceTopic, partition, offset,
                    FailureStage.VALIDATION, outcome.summary(), mappedJsonLd, outcome.reportTurtle());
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
                manifest.shapesVersion(), pipelineVersion);

        Headers headers = baseHeaders(record.headers(), sourceTopic, partition, offset);
        headers.add(SemanticHeaders.FAILURE_STAGE, bytes(stage.wireName()));
        headers.add(SemanticHeaders.FAILURE_REASON, bytes(truncate(reason)));

        context.forward(new Record<>(record.key(), ProcessedRecord.deadLetter(envelope),
                record.timestamp(), headers));
        metrics.deadLettered(route.id(), stage.wireName());
        LOG.warn("Record quarantined: route={} stage={} source={}-{}@{} reason={}",
                route.id(), stage.wireName(), sourceTopic, partition, offset, truncate(reason));
    }

    /** §4.3: provenance and artefact versions on every record the layer produces. */
    private Headers baseHeaders(Headers inherited, String sourceTopic, int partition, long offset) {
        Headers headers = new RecordHeaders();
        // The producer's own headers are carried through untouched (S14).
        for (Header header : inherited) {
            headers.add(header);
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
