/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.validation;

import eu.ai4work.semantic.config.ArtefactManifest.Namespaces;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.RDFNode;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.rdf.model.Statement;
import org.apache.jena.vocabulary.RDF;

/**
 * The parts of the semantic-topic message contract that hold for every route,
 * whatever its shapes say (spec §4.3, S8). Domain shapes can only constrain
 * nodes they target; these checks cover what no domain shape can see:
 *
 * <ul>
 *   <li><b>Typed nodes (§4.3)</b> — "one or more typed nodes each carrying an
 *       {@code @id}". An untyped subject is invisible to every
 *       {@code sh:targetClass} shape, so without this check it would be
 *       published unvalidated — e.g. a replenishment whose
 *       {@code trigger_order_id} names an order absent from the schedule.</li>
 *   <li><b>Instance namespace (S8)</b> — every individual is minted in the
 *       instance namespace, never in a vocabulary one.</li>
 *   <li><b>Vocabulary namespace (S8)</b> — every predicate and class used is
 *       owned by a vocabulary namespace.</li>
 * </ul>
 *
 * Violations are reported through the same SHACL report as the shapes
 * (see {@link ShapeValidator}), so the dead-letter envelope has one format.
 */
public final class OutputContract {

    /** Source-constraint-component IRIs used in the merged SHACL report. */
    public static final String COMPONENT_NS = "https://ontology.ai4work.eu/shapes/contract#";
    public static final String TYPED_NODE = COMPONENT_NS + "TypedNodeConstraintComponent";
    public static final String INSTANCE_NAMESPACE = COMPONENT_NS + "InstanceNamespaceConstraintComponent";
    public static final String VOCABULARY_NAMESPACE = COMPONENT_NS + "VocabularyNamespaceConstraintComponent";

    /** One contract violation; {@code path} may be null. */
    public record Violation(String focusNode, String path, String message, String component) {
    }

    private final Namespaces namespaces;

    public OutputContract(Namespaces namespaces) {
        this.namespaces = namespaces;
    }

    public List<Violation> check(Model model) {
        List<Violation> violations = new ArrayList<>();
        Set<Resource> subjects = new LinkedHashSet<>(model.listSubjects().toList());

        for (Resource subject : subjects) {
            String iri = subject.isURIResource() ? subject.getURI() : subject.toString();
            if (!model.contains(subject, RDF.type, (RDFNode) null)) {
                violations.add(new Violation(iri, null,
                        "Node has no rdf:type. Every node on a semantic topic must be typed (§4.3); an untyped "
                                + "node is usually a reference to an entity the event does not describe "
                                + "(a dangling identifier in the source payload).",
                        TYPED_NODE));
            }
            if (subject.isURIResource() && !namespaces.isInstance(iri)) {
                violations.add(new Violation(iri, null,
                        "Individual is not in the instance namespace " + namespaces.instance()
                                + " (S8: individuals and vocabulary are kept in separate namespaces).",
                        INSTANCE_NAMESPACE));
            }
        }

        for (Statement statement : model.listStatements().toList()) {
            String predicate = statement.getPredicate().getURI();
            if (RDF.type.getURI().equals(predicate)) {
                RDFNode type = statement.getObject();
                if (!type.isURIResource() || !namespaces.isVocabulary(type.asResource().getURI())) {
                    violations.add(new Violation(iri(statement.getSubject()), predicate,
                            "Class " + type + " is not owned by a vocabulary namespace " + namespaces.vocabulary()
                                    + " (S8).",
                            VOCABULARY_NAMESPACE));
                }
            } else if (!namespaces.isVocabulary(predicate)) {
                violations.add(new Violation(iri(statement.getSubject()), predicate,
                        "Property is not owned by a vocabulary namespace " + namespaces.vocabulary() + " (S8).",
                        VOCABULARY_NAMESPACE));
            }
        }
        return violations;
    }

    private static String iri(Resource resource) {
        return resource.isURIResource() ? resource.getURI() : resource.toString();
    }
}
