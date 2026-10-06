/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.routing;

import java.nio.file.Path;

/**
 * One binding of a source topic to the artefacts that process it
 * (spec SEM-01 §4.2). A topic with no route is never subscribed (S14).
 */
public record Route(
        String id,
        String description,
        String sourceTopic,
        Path mappingFile,
        Path shapesFile,
        Path contextFile,
        String semanticTopic,
        String deadLetterTopic,
        boolean enabled) {
}
