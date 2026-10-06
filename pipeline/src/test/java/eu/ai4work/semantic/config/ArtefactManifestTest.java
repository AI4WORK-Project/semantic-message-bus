/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import eu.ai4work.semantic.support.TestArtefacts;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** S8 / Q1: the namespaces must be fixed, and kept separate. */
class ArtefactManifestTest {

    @Test
    void loadsVersionsAndNamespaces() {
        ArtefactManifest manifest = ArtefactManifest.load(TestArtefacts.root());
        assertThat(manifest.namespaces().instance()).isEqualTo("https://data.ai4work.eu/");
        assertThat(manifest.namespaces().isVocabulary("https://ontology.ai4work.eu/msws#FillingTask")).isTrue();
        assertThat(manifest.namespaces().isVocabulary("https://ontology.ai4work.eu/shapes/msws#X")).isFalse();
        assertThat(manifest.namespaces().isInstance("https://data.ai4work.eu/order/15")).isTrue();
    }

    @Test
    void aManifestWithoutNamespacesIsRejected(@TempDir Path tmp) throws IOException {
        Files.writeString(tmp.resolve("manifest.yaml"), """
                artefactsVersion: 1
                ontologyVersion: 1
                mappingsVersion: 1
                shapesVersion: 1
                """);
        assertThatThrownBy(() -> ArtefactManifest.load(tmp))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("namespaces");
    }

    @Test
    void overlappingInstanceAndVocabularyNamespacesAreRejected(@TempDir Path tmp) throws IOException {
        Files.writeString(tmp.resolve("manifest.yaml"), """
                artefactsVersion: 1
                ontologyVersion: 1
                mappingsVersion: 1
                shapesVersion: 1
                namespaces:
                  instance: https://ai4work.eu/
                  vocabulary: [https://ai4work.eu/msws#]
                """);
        assertThatThrownBy(() -> ArtefactManifest.load(tmp))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("overlaps");
    }
}
