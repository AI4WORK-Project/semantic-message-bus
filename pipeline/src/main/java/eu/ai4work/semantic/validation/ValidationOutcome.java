/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.validation;

import java.util.List;

/**
 * Result of stage 3. When the graph does not conform, the full SHACL report is
 * carried along in Turtle so the dead-letter record can explain the failure
 * rather than merely record it (S9).
 */
public record ValidationOutcome(boolean conforms, String reportTurtle, List<String> messages) {

    public String summary() {
        if (conforms) {
            return "conforms";
        }
        return messages.isEmpty()
                ? "does not conform to the shapes"
                : String.join(" | ", messages.subList(0, Math.min(messages.size(), 3)));
    }
}
