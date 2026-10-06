/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.mapping;

import java.util.ArrayList;
import java.util.List;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.RDFNode;
import org.apache.jena.rdf.model.Statement;

/**
 * S7, enforced in code as well as in the shapes: <em>blank nodes are not
 * permitted in pipeline output</em>. A blank node cannot be referenced across
 * messages, deduplicated on replay or queried by identity, so a mapping that
 * emits one is a defect in the mapping, not a data error — it is reported at
 * the mapping stage, before validation runs.
 */
public final class OutputInvariants {

    private OutputInvariants() {
    }

    /** @throws MappingException if the graph contains any blank node. */
    public static void requireNoBlankNodes(Model model) {
        List<String> offenders = new ArrayList<>();
        for (Statement statement : model.listStatements().toList()) {
            if (statement.getSubject().isAnon()) {
                offenders.add("subject of <" + statement.getPredicate().getURI() + ">");
            }
            RDFNode object = statement.getObject();
            if (object.isAnon()) {
                offenders.add("object of <" + statement.getPredicate().getURI() + ">");
            }
            if (offenders.size() >= 5) {
                break;
            }
        }
        if (!offenders.isEmpty()) {
            throw new MappingException("Mapped graph contains blank nodes, which S7 forbids: "
                    + String.join(", ", offenders)
                    + ". Give the affected node an explicit subject-map template.");
        }
    }
}
