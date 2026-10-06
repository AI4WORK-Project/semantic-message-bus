/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.model;

/**
 * Header names of spec SEM-01 §4.3 (Q5). Provenance and version headers are the
 * mechanism by which a consumer can cope with a mixed-version window during a
 * rolling upgrade (S11) and trace any semantic record back to the exact record
 * and artefacts that produced it.
 */
public final class SemanticHeaders {

    public static final String ONTOLOGY_VERSION = "ai4work.ontology.version";
    public static final String MAPPING_VERSION = "ai4work.mapping.version";
    /** Not in the §4.3 table; shapes version them independently of the mapping (Q5). */
    public static final String SHAPES_VERSION = "ai4work.shapes.version";
    public static final String PIPELINE_VERSION = "ai4work.pipeline.version";
    public static final String SOURCE_TOPIC = "ai4work.source.topic";
    public static final String SOURCE_PARTITION = "ai4work.source.partition";
    public static final String SOURCE_OFFSET = "ai4work.source.offset";
    /** Not in the §4.3 table; identifies the routing-registry entry (Q5). */
    public static final String ROUTE_ID = "ai4work.route.id";
    /** Dead-letter records only. */
    public static final String FAILURE_STAGE = "ai4work.failure.stage";
    public static final String FAILURE_REASON = "ai4work.failure.reason";

    private SemanticHeaders() {
    }
}
