/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.config;

import eu.ai4work.semantic.routing.Route;
import eu.ai4work.semantic.routing.RoutingRegistry;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.rdf.model.RDFNode;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.rdf.model.Statement;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFParser;
import org.apache.jena.riot.RiotException;
import org.apache.jena.vocabulary.OWL;
import org.apache.jena.vocabulary.RDF;

/**
 * Deployment-time consistency of the pinned artefact set (spec S10, S13).
 *
 * <p>S13 says ontologies, mappings and shapes are versioned together "and
 * loaded by the pipeline at deployment". The pipeline needs no ontology on the
 * hot path (no reasoning, S4), so the ontologies are loaded here instead, once,
 * to check what a human would otherwise have to check by hand:
 *
 * <ul>
 *   <li><b>Version pin (S10/S11).</b> {@code manifest.ontologyVersion} equals
 *       the {@code owl:versionInfo} of every loaded ontology, so the version a
 *       consumer reads in {@code ai4work.ontology.version} is the one actually
 *       deployed.</li>
 *   <li><b>Every vocabulary term is declared.</b> Each class or property in a
 *       vocabulary namespace that an enabled route's mapping or shapes refer
 *       to is declared in the ontologies. This is the check spec Annex A asks
 *       for ("property names ... must be verified against the current
 *       msws.ttl"), automated: a renamed or misspelt term fails the deployment
 *       instead of silently producing a graph no shape targets (S3).</li>
 * </ul>
 */
public final class ArtefactConsistency {

    private static final String ONTOLOGIES_DIR = "ontologies";

    private ArtefactConsistency() {
    }

    /** Loaded ontologies, for callers that want to report on them. */
    public record Report(int ontologyFiles, int declaredTerms, int checkedTerms) {
    }

    /** @throws IllegalStateException listing every inconsistency found. */
    public static Report verify(Path artefactsDir, ArtefactManifest manifest, RoutingRegistry registry) {
        ArtefactManifest.Namespaces ns = manifest.namespaces();
        List<Path> ontologyFiles = ontologyFiles(artefactsDir);
        List<String> problems = new ArrayList<>();

        Model ontologies = ModelFactory.createDefaultModel();
        for (Path file : ontologyFiles) {
            Model one = parse(file);
            ontologies.add(one);
            List<Resource> headers = one.listSubjectsWithProperty(RDF.type, OWL.Ontology).toList();
            if (headers.isEmpty()) {
                problems.add(file.getFileName() + " declares no owl:Ontology");
            }
            for (Resource header : headers) {
                Statement version = header.getProperty(OWL.versionInfo);
                if (version == null) {
                    problems.add(file.getFileName() + " (" + header + ") has no owl:versionInfo");
                } else if (!version.getString().equals(manifest.ontologyVersion())) {
                    problems.add(file.getFileName() + " has owl:versionInfo '" + version.getString()
                            + "' but manifest.yaml pins ontologyVersion '" + manifest.ontologyVersion() + "'");
                }
            }
        }

        Set<String> declared = new TreeSet<>();
        for (Resource subject : ontologies.listSubjectsWithProperty(RDF.type).toList()) {
            if (subject.isURIResource() && ns.isVocabulary(subject.getURI())) {
                declared.add(subject.getURI());
            }
        }

        Set<String> checked = new TreeSet<>();
        for (Route route : registry.enabledRoutes()) {
            checkReferences(route.id(), "mapping", route.mappingFile(), ns, declared, checked, problems);
            checkReferences(route.id(), "shapes", route.shapesFile(), ns, declared, checked, problems);
        }

        if (!problems.isEmpty()) {
            throw new IllegalStateException("Semantic artefacts are inconsistent; refusing to deploy:\n  - "
                    + String.join("\n  - ", problems));
        }
        return new Report(ontologyFiles.size(), declared.size(), checked.size());
    }

    private static void checkReferences(String routeId, String kind, Path file, ArtefactManifest.Namespaces ns,
                                        Set<String> declared, Set<String> checked, List<String> problems) {
        Set<String> referenced = new TreeSet<>();
        for (Statement statement : parse(file).listStatements().toList()) {
            collect(statement.getSubject(), ns, referenced);
            collect(statement.getPredicate(), ns, referenced);
            collect(statement.getObject(), ns, referenced);
        }
        checked.addAll(referenced);
        for (String term : referenced) {
            if (!declared.contains(term)) {
                problems.add("route '" + routeId + "' " + kind + " " + file.getFileName()
                        + " refers to <" + term + ">, which no ontology under " + ONTOLOGIES_DIR + "/ declares");
            }
        }
    }

    private static void collect(RDFNode node, ArtefactManifest.Namespaces ns, Set<String> into) {
        if (node.isURIResource() && ns.isVocabulary(node.asResource().getURI())) {
            into.add(node.asResource().getURI());
        }
    }

    private static List<Path> ontologyFiles(Path artefactsDir) {
        Path dir = artefactsDir.resolve(ONTOLOGIES_DIR);
        if (!Files.isDirectory(dir)) {
            throw new IllegalStateException("No " + ONTOLOGIES_DIR + "/ directory under " + artefactsDir
                    + " (S13: ontologies are versioned with the mappings and shapes)");
        }
        try (Stream<Path> files = Files.list(dir)) {
            List<Path> ttl = files.filter(p -> p.toString().endsWith(".ttl")).sorted().toList();
            if (ttl.isEmpty()) {
                throw new IllegalStateException("No .ttl ontologies under " + dir);
            }
            return ttl;
        } catch (IOException e) {
            throw new IllegalStateException("Cannot list ontologies under " + dir, e);
        }
    }

    private static Model parse(Path file) {
        Model model = ModelFactory.createDefaultModel();
        try (InputStream in = Files.newInputStream(file)) {
            RDFParser.create().source(in).lang(Lang.TURTLE).parse(model);
        } catch (IOException | RiotException e) {
            throw new IllegalStateException("Cannot parse " + file + ": " + e.getMessage(), e);
        }
        return model;
    }
}
