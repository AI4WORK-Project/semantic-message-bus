/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.serialization;

import com.apicatalog.jsonld.JsonLd;
import com.apicatalog.jsonld.JsonLdError;
import com.apicatalog.jsonld.document.Document;
import com.apicatalog.jsonld.document.JsonDocument;
import com.apicatalog.jsonld.document.RdfDocument;
import com.apicatalog.jsonld.http.media.MediaType;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonString;
import jakarta.json.JsonStructure;
import jakarta.json.JsonValue;
import jakarta.json.JsonWriter;
import jakarta.json.JsonWriterFactory;
import jakarta.json.stream.JsonGenerator;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFDataMgr;

/**
 * The JSON-LD half of stage 2 (spec SEM-01 §4.1: "transform the record into a
 * JSON-LD document"): serialize the mapped graph as a JSON-LD document (S6) compacted against the project context, in the shape
 * shown in Annex A — an {@code @context} plus an {@code @graph} of typed nodes,
 * each carrying an {@code @id}.
 *
 * <p>The output is <em>canonically ordered</em>: graph nodes are sorted by
 * {@code @id}, keys within a node are sorted with {@code @id} and {@code @type}
 * first, and multi-valued properties are sorted. RDF defines no order for any
 * of these (RDF lists excepted — {@code @list} members keep their order), so
 * fixing one costs nothing and buys something the design relies
 * on: reprocessing a record produces byte-identical output, which is what makes
 * at-least-once delivery and dead-letter replay safe to reason about (§8.3).
 */
public final class JsonLdSerializer {

    private static final Comparator<String> KEY_ORDER = Comparator
            .comparingInt((String key) -> switch (key) {
                case "@context" -> 0;
                case "@id" -> 1;
                case "@type" -> 2;
                case "@graph" -> 9;
                default -> 5;
            })
            .thenComparing(Comparator.naturalOrder());

    private final JsonObject context;
    private final JsonWriterFactory writerFactory;

    private JsonLdSerializer(JsonObject context, boolean pretty) {
        this.context = context;
        this.writerFactory = Json.createWriterFactory(
                pretty ? Map.of(JsonGenerator.PRETTY_PRINTING, true) : Map.of());
    }

    public static JsonLdSerializer load(Path contextFile, boolean pretty) {
        try (InputStream in = Files.newInputStream(contextFile)) {
            JsonObject document = Json.createReader(in).readObject();
            if (!document.containsKey("@context")) {
                throw new IllegalStateException("Context file " + contextFile + " has no @context");
            }
            return new JsonLdSerializer(document, pretty);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read JSON-LD context " + contextFile, e);
        }
    }

    public byte[] serialize(Model model) {
        StringWriter nquads = new StringWriter();
        RDFDataMgr.write(nquads, model, Lang.NQUADS);
        try {
            Document rdf = RdfDocument.of(MediaType.N_QUADS, new StringReader(nquads.toString()));
            JsonArray expanded = JsonLd.fromRdf(rdf).get();
            JsonObject compacted = JsonLd.compact(JsonDocument.of(expanded), JsonDocument.of(context)).get();
            JsonObject canonical = (JsonObject) canonicalize(withGraph(compacted));
            return write(canonical);
        } catch (JsonLdError e) {
            throw new IllegalStateException("Cannot serialize the validated graph as JSON-LD: "
                    + e.getMessage(), e);
        }
    }

    /**
     * Compaction of a single-node graph yields a bare node object. Always
     * presenting an {@code @graph} keeps the message contract of §4.3 uniform,
     * so consumers need one code path regardless of how many nodes an event has.
     */
    private JsonObject withGraph(JsonObject compacted) {
        if (compacted.containsKey("@graph")) {
            return compacted;
        }
        JsonObjectBuilder node = Json.createObjectBuilder();
        compacted.forEach((key, value) -> {
            if (!"@context".equals(key)) {
                node.add(key, value);
            }
        });
        JsonObject built = node.build();
        JsonObjectBuilder result = Json.createObjectBuilder()
                .add("@context", compacted.getOrDefault("@context", context.get("@context")));
        result.add("@graph", built.isEmpty()
                ? Json.createArrayBuilder().build()
                : Json.createArrayBuilder().add(built).build());
        return result.build();
    }

    private static JsonValue canonicalize(JsonValue value) {
        return switch (value.getValueType()) {
            case OBJECT -> {
                JsonObject object = value.asJsonObject();
                List<String> keys = new ArrayList<>(object.keySet());
                keys.sort(KEY_ORDER);
                JsonObjectBuilder builder = Json.createObjectBuilder();
                for (String key : keys) {
                    JsonValue member = object.get(key);
                    // An @list is an ordered RDF collection: its members keep
                    // their order. Every other array is an unordered set.
                    builder.add(key, "@list".equals(key) && member.getValueType() == JsonValue.ValueType.ARRAY
                            ? canonicalizeOrdered(member.asJsonArray())
                            : canonicalize(member));
                }
                yield builder.build();
            }
            case ARRAY -> {
                List<JsonValue> members = new ArrayList<>();
                value.asJsonArray().forEach(member -> members.add(canonicalize(member)));
                members.sort(Comparator.comparing(JsonLdSerializer::sortKey));
                JsonArrayBuilder builder = Json.createArrayBuilder();
                members.forEach(builder::add);
                yield builder.build();
            }
            default -> value;
        };
    }

    private static JsonValue canonicalizeOrdered(JsonArray array) {
        JsonArrayBuilder builder = Json.createArrayBuilder();
        array.forEach(member -> builder.add(canonicalize(member)));
        return builder.build();
    }

    /** Orders array members by identity: {@code @id} for nodes, the lexical form otherwise. */
    private static String sortKey(JsonValue value) {
        if (value instanceof JsonObject object) {
            JsonValue id = object.get("@id");
            if (id instanceof JsonString string) {
                return "1:" + string.getString();
            }
            JsonValue literal = object.get("@value");
            if (literal != null) {
                return "2:" + literal;
            }
            return "3:" + object;
        }
        if (value instanceof JsonString string) {
            return "0:" + string.getString();
        }
        return "4:" + value;
    }

    private byte[] write(JsonStructure json) {
        StringWriter out = new StringWriter();
        try (JsonWriter writer = writerFactory.createWriter(out)) {
            writer.write(json);
        }
        String text = out.toString();
        if (!text.endsWith("\n")) {
            text = text + "\n";
        }
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
