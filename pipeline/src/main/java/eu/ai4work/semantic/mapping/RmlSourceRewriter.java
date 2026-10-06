/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.mapping;

import io.carml.vocab.Carml;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.Property;
import org.apache.jena.rdf.model.RDFNode;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.rdf.model.Statement;
import org.apache.jena.vocabulary.RDF;

/**
 * Adapts engine-neutral RML to the way CARML addresses in-memory input.
 *
 * <p>The committed mappings declare a plain named source
 * ({@code rml:source "mfg-schedule-output"}), which is what the YARRRML
 * compiler emits and what other RML engines — RMLStreamer, the scale-out
 * fallback of spec §6 — understand. CARML instead expects a
 * {@code carml:Stream} node carrying a {@code carml:streamName}. Doing the
 * translation here, at load time, keeps the artefacts in the repository
 * engine-neutral and confines the engine-specific detail to one tested class.
 */
public final class RmlSourceRewriter {

    private static final String RML_NS = "http://semweb.mmlab.be/ns/rml#";

    private RmlSourceRewriter() {
    }

    /** The rewritten mapping plus the names of the streams it expects to be fed. */
    public record Result(Model mapping, Set<String> streamNames) {
    }

    public static Result rewrite(Model mapping) {
        Property source = mapping.createProperty(RML_NS + "source");
        Property streamName = mapping.createProperty(Carml.streamName);
        Resource streamType = mapping.createResource(Carml.Stream);

        List<Statement> literalSources = mapping.listStatements(null, source, (RDFNode) null)
                .toList().stream()
                .filter(statement -> statement.getObject().isLiteral())
                .toList();

        Set<String> names = new LinkedHashSet<>();
        for (Statement statement : literalSources) {
            String name = statement.getObject().asLiteral().getString();
            if (name.isBlank()) {
                throw new MappingException("RML mapping declares an empty rml:source name");
            }
            names.add(name);
            Resource stream = mapping.createResource()
                    .addProperty(RDF.type, streamType)
                    .addProperty(streamName, name);
            mapping.remove(statement);
            mapping.add(statement.getSubject(), source, stream);
        }
        return new Result(mapping, names);
    }
}
