/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.topology;

/**
 * What a record became: a JSON-LD document bound for the semantic topic, or a
 * dead-letter envelope bound for quarantine (spec SEM-01 §4.1 stage 4).
 */
public record ProcessedRecord(boolean conformant, byte[] value) {

    public static ProcessedRecord semantic(byte[] jsonLd) {
        return new ProcessedRecord(true, jsonLd);
    }

    public static ProcessedRecord deadLetter(byte[] envelope) {
        return new ProcessedRecord(false, envelope);
    }
}
