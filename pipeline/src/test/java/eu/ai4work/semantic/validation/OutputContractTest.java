/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.validation;

import static org.assertj.core.api.Assertions.assertThat;

import eu.ai4work.semantic.mapping.RmlMappingEngine;
import eu.ai4work.semantic.support.TestArtefacts;
import java.util.List;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.vocabulary.RDF;
import org.junit.jupiter.api.Test;

/** Route-independent message contract: §4.3 typed nodes, S8 namespace separation. */
class OutputContractTest {

    private static final String D = "https://data.ai4work.eu/";
    private static final String MSWS = "https://ontology.ai4work.eu/msws#";

    private final OutputContract contract = new OutputContract(TestArtefacts.namespaces());

    @Test
    void theRealManufacturingOutputSatisfiesTheContract() {
        Model mapped = RmlMappingEngine.load(TestArtefacts.resolve("mappings/msws/fbk-solution.rml.ttl"))
                .map(TestArtefacts.readTestPayload("valid-schedule.json"));
        assertThat(contract.check(mapped)).isEmpty();
    }

    @Test
    void anUntypedNodeViolatesTheTypedNodeRule() {
        Model m = ModelFactory.createDefaultModel();
        m.createResource(D + "fillingtask/99")
                .addProperty(m.createProperty(MSWS + "waitsForTask"), m.createResource(D + "replenishtask/99"));

        List<OutputContract.Violation> violations = contract.check(m);

        assertThat(violations).extracting(OutputContract.Violation::component)
                .contains(OutputContract.TYPED_NODE);
        assertThat(violations).extracting(OutputContract.Violation::focusNode)
                .contains(D + "fillingtask/99");
    }

    @Test
    void anIndividualMintedInTheVocabularyNamespaceViolatesS8() {
        Model m = ModelFactory.createDefaultModel();
        m.createResource(MSWS + "order-15").addProperty(RDF.type, m.createResource(MSWS + "PackagingOrder"));

        assertThat(contract.check(m)).extracting(OutputContract.Violation::component)
                .containsExactly(OutputContract.INSTANCE_NAMESPACE);
    }

    @Test
    void aPropertyOrClassOutsideTheVocabularyNamespacesViolatesS8() {
        Model m = ModelFactory.createDefaultModel();
        m.createResource(D + "order/15")
                .addProperty(RDF.type, m.createResource("http://example.org/Order"))
                .addProperty(m.createProperty("http://example.org/due"), "tomorrow");

        assertThat(contract.check(m)).extracting(OutputContract.Violation::component)
                .containsOnly(OutputContract.VOCABULARY_NAMESPACE)
                .hasSize(2);
    }
}
