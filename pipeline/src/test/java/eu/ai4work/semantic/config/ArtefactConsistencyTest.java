/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import eu.ai4work.semantic.routing.RoutingRegistry;
import eu.ai4work.semantic.support.TestArtefacts;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** S10/S13: the pinned artefact set is checked for consistency at deployment. */
class ArtefactConsistencyTest {

    @Test
    void theAgricultureRouteIsConsistentOnceSwitchedOn() {
        Path root = TestArtefacts.root();
        ArtefactConsistency.Report report = ArtefactConsistency.verify(root, ArtefactManifest.load(root),
                RoutingRegistry.load(root, Set.of("agriculture-box-transport")));

        assertThat(report.declaredTerms()).isGreaterThanOrEqualTo(report.checkedTerms());
    }

    @Test
    void theRealArtefactsAreConsistent() {
        Path root = TestArtefacts.root();
        ArtefactConsistency.Report report = ArtefactConsistency.verify(
                root, ArtefactManifest.load(root), RoutingRegistry.load(root));

        assertThat(report.ontologyFiles()).isEqualTo(3);
        assertThat(report.checkedTerms()).isPositive();
        assertThat(report.declaredTerms()).isGreaterThanOrEqualTo(report.checkedTerms());
    }

    @Test
    void aManifestVersionThatDoesNotMatchTheOntologiesRefusesToDeploy(@TempDir Path tmp) throws IOException {
        Path root = TestArtefacts.copyTo(tmp);
        replace(root.resolve("manifest.yaml"), "ontologyVersion: 0.2.0-placeholder", "ontologyVersion: 9.9.9");

        assertThatThrownBy(() -> ArtefactConsistency.verify(root, ArtefactManifest.load(root), RoutingRegistry.load(root)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("owl:versionInfo '0.2.0-placeholder'")
                .hasMessageContaining("'9.9.9'");
    }

    @Test
    void aMappingTermTheOntologyDoesNotDeclareRefusesToDeploy(@TempDir Path tmp) throws IOException {
        // The failure mode spec Annex A warns about: a property renamed in the
        // ontology (or misspelt in the mapping) would otherwise produce a graph
        // no shape targets, and conform silently.
        Path root = TestArtefacts.copyTo(tmp);
        replace(root.resolve("mappings/msws/fbk-solution.rml.ttl"), "msws:hasOrderID", "msws:hasOrderNumber");

        assertThatThrownBy(() -> ArtefactConsistency.verify(root, ArtefactManifest.load(root), RoutingRegistry.load(root)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("https://ontology.ai4work.eu/msws#hasOrderNumber")
                .hasMessageContaining("no ontology under ontologies/ declares");
    }

    @Test
    void aShapeTargetingAnUndeclaredClassRefusesToDeploy(@TempDir Path tmp) throws IOException {
        Path root = TestArtefacts.copyTo(tmp);
        replace(root.resolve("shapes/msws/fbk-solution.shapes.ttl"),
                "sh:targetClass msws:PackagingOrder", "sh:targetClass msws:PackingOrder");

        assertThatThrownBy(() -> ArtefactConsistency.verify(root, ArtefactManifest.load(root), RoutingRegistry.load(root)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("msws#PackingOrder");
    }

    static void replace(Path file, String from, String to) throws IOException {
        String text = Files.readString(file);
        assertThat(text).contains(from);
        Files.writeString(file, text.replace(from, to));
    }
}
