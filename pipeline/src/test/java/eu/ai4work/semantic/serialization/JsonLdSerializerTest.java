/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.serialization;

import static org.assertj.core.api.Assertions.assertThat;

import eu.ai4work.semantic.support.TestArtefacts;
import java.nio.charset.StandardCharsets;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.rdf.model.RDFList;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFParser;
import org.junit.jupiter.api.Test;

/** §8.3 canonical ordering must never change what the document means. */
class JsonLdSerializerTest {

    private final JsonLdSerializer serializer =
            JsonLdSerializer.load(TestArtefacts.resolve("context/ai4work.context.jsonld"), false);

    @Test
    void rdfListOrderIsPreservedWhileEverythingElseIsSorted() {
        Model m = ModelFactory.createDefaultModel();
        Resource subject = m.createResource("https://data.ai4work.eu/sequence/1");
        RDFList list = m.createList(m.createTypedLiteral(3), m.createTypedLiteral(1), m.createTypedLiteral(2));
        subject.addProperty(m.createProperty("https://ontology.ai4work.eu/msws#steps"), list);

        String json = new String(serializer.serialize(m), StandardCharsets.UTF_8);
        Model reread = ModelFactory.createDefaultModel();
        RDFParser.fromString(json, Lang.JSONLD).parse(reread);

        assertThat(json).contains("@list");
        assertThat(reread.isIsomorphicWith(m)).as("list order must survive: " + json).isTrue();
    }

    @Test
    void graphNodesAreSortedById() {
        Model m = ModelFactory.createDefaultModel();
        m.createResource("https://data.ai4work.eu/b").addProperty(m.createProperty("https://ontology.ai4work.eu/msws#p"), "x");
        m.createResource("https://data.ai4work.eu/a").addProperty(m.createProperty("https://ontology.ai4work.eu/msws#p"), "y");

        String json = new String(serializer.serialize(m), StandardCharsets.UTF_8);

        assertThat(json.indexOf("d:a")).isLessThan(json.indexOf("d:b"));
    }
}
