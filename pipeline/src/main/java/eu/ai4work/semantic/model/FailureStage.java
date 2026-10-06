/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.model;

/** Where a record stopped (spec SEM-01 §4.3, dead-letter value). */
public enum FailureStage {
    MAPPING("mapping"),
    VALIDATION("validation");

    private final String wireName;

    FailureStage(String wireName) {
        this.wireName = wireName;
    }

    public String wireName() {
        return wireName;
    }
}
