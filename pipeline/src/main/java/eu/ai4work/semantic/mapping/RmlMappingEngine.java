/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.mapping;

import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.logicalsourceresolver.JsonPathResolver;
import io.carml.model.TriplesMap;
import io.carml.util.RmlMappingLoader;
import io.carml.util.jena.JenaCollectors;
import io.carml.util.jena.JenaConverters;
import io.carml.vocab.Rdf;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFDataMgr;
import org.apache.jena.riot.RDFParser;
import org.apache.jena.riot.RiotException;
import org.apache.jena.sparql.core.DatasetGraph;
import org.eclipse.rdf4j.rio.RDFFormat;

/**
 * Stage 2 of the pipeline (spec SEM-01 §4.1): turn a native record into an
 * ontology-typed graph by executing the RML mapping bound to its topic.
 *
 * <p>Declarative by construction (S3): this class contains no knowledge of any
 * payload. Field paths, class assignments and the IRI templates that mint
 * identities (S7) all live in the mapping artefact.
 *
 * <p>Instances are cheap to use but are <em>not</em> thread-safe; the topology
 * holds one per stream thread.
 */
public final class RmlMappingEngine {

    private final Set<TriplesMap> triplesMaps;
    private final RdfRmlMapper mapper;
    private final Set<String> streamNames;
    private final Path mappingFile;

    private RmlMappingEngine(Path mappingFile, Set<TriplesMap> triplesMaps,
                             RdfRmlMapper mapper, Set<String> streamNames) {
        this.mappingFile = mappingFile;
        this.triplesMaps = triplesMaps;
        this.mapper = mapper;
        this.streamNames = streamNames;
    }

    public static RmlMappingEngine load(Path rmlTurtle) {
        org.apache.jena.rdf.model.Model raw = ModelFactory.createDefaultModel();
        try (InputStream in = Files.newInputStream(rmlTurtle)) {
            RDFParser.create().source(in).lang(Lang.TURTLE).parse(raw);
        } catch (IOException | RiotException e) {
            throw new MappingException("Cannot read RML mapping " + rmlTurtle, e);
        }

        RmlSourceRewriter.Result rewritten = RmlSourceRewriter.rewrite(raw);
        if (rewritten.streamNames().isEmpty()) {
            throw new MappingException("RML mapping " + rmlTurtle
                    + " declares no named source; the pipeline feeds records by stream name");
        }

        StringWriter turtle = new StringWriter();
        RDFDataMgr.write(turtle, rewritten.mapping(), Lang.TURTLE);

        Set<TriplesMap> triplesMaps = RmlMappingLoader.build().load(RDFFormat.TURTLE,
                new ByteArrayInputStream(turtle.toString().getBytes(StandardCharsets.UTF_8)));
        if (triplesMaps.isEmpty()) {
            throw new MappingException("RML mapping " + rmlTurtle + " contains no triples maps");
        }

        RdfRmlMapper mapper = RdfRmlMapper.builder()
                .triplesMaps(triplesMaps)
                .setLogicalSourceResolver(Rdf.Ql.JsonPath, JsonPathResolver::getInstance)
                .build();

        return new RmlMappingEngine(rmlTurtle, triplesMaps, mapper, rewritten.streamNames());
    }

    public int triplesMapCount() {
        return triplesMaps.size();
    }

    public Set<String> streamNames() {
        return streamNames;
    }

    /**
     * Maps one record. The same payload is offered under every stream name the
     * mapping declares: a message is a single self-contained document, so all
     * logical sources of a route resolve against it.
     */
    public org.apache.jena.rdf.model.Model map(byte[] payload) {
        if (payload == null || payload.length == 0) {
            throw new MappingException("Record has no payload to map");
        }
        Map<String, InputStream> inputs = new HashMap<>();
        for (String name : streamNames) {
            inputs.put(name, new ByteArrayInputStream(payload));
        }
        org.eclipse.rdf4j.model.Model mapped;
        try {
            mapped = mapper.mapToModel(inputs);
        } catch (RuntimeException e) {
            throw new MappingException("RML mapping " + mappingFile.getFileName()
                    + " failed on this record: " + rootCause(e), e);
        }
        if (mapped.isEmpty()) {
            throw new MappingException("RML mapping " + mappingFile.getFileName()
                    + " produced no statements for this record");
        }
        return toJena(mapped);
    }

    /**
     * CARML builds on RDF4J and Jena executes the SHACL validation, so the graph
     * crosses one library boundary per record. This uses CARML's own
     * {@code carml-converters-jena} bridge (statement-by-statement, in memory)
     * rather than a serialize/reparse round trip: per-event graphs are small
     * (spec §8.1), so the cost is negligible either way, but this keeps the
     * conversion a single well-tested call instead of a private RDF format.
     */
    private static org.apache.jena.rdf.model.Model toJena(org.eclipse.rdf4j.model.Model rdf4j) {
        DatasetGraph dataset = rdf4j.stream()
                .map(JenaConverters::toQuad)
                .collect(JenaCollectors.toDatasetGraph());
        return ModelFactory.createModelForGraph(dataset.getDefaultGraph());
    }

    private static String rootCause(Throwable t) {
        Throwable cause = t;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        return cause.getClass().getSimpleName() + ": " + cause.getMessage();
    }
}
