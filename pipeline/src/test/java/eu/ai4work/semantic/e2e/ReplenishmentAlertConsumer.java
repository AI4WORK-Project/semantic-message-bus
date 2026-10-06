/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.e2e;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Collection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.rdf.model.Property;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.rdf.model.Statement;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFParser;
import org.apache.jena.vocabulary.RDF;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Reference downstream consumer for spec P3 ("a consumer reacts to
 * ontology-typed events end to end"), after the replenishment-alert routing
 * case of D4.2.
 *
 * <p>It knows nothing about the FBK scheduler's JSON — no {@code drawer},
 * {@code order_id} or {@code operator_order_lists} field names appear here.
 * It reads JSON-LD from the semantic topic, selects nodes <em>by class</em>
 * ({@code msws:ReplenishTask}), follows ontology properties to the filling
 * task that waits for each replenishment and to the operator that task is
 * assigned to, and publishes one alert per replenishment addressed to that
 * operator — D4.8's "dispatch alerts to the corresponding operator role". A second producer mapped to the same
 * ontology would trigger alerts with no change to this class — which is the
 * point of the semantic layer.
 *
 * <p>It is a demonstrator used by the end-to-end suite (E2E-10), not a
 * deployed component.
 */
public final class ReplenishmentAlertConsumer implements Runnable {

    static final String MSWS = "https://ontology.ai4work.eu/msws#";
    private static final ObjectMapper JSON = new ObjectMapper();

    /** One alert: which task, which drawer, with what, what it blocks, and who to tell. */
    public record Alert(String task, int drawer, String replenishWith, String blockedTask, String operator) {
    }

    private final String bootstrap;
    private final String semanticTopic;
    private final String alertTopic;
    private final String groupId;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final CountDownLatch assigned = new CountDownLatch(1);

    public ReplenishmentAlertConsumer(String bootstrap, String semanticTopic, String alertTopic, String groupId) {
        this.bootstrap = bootstrap;
        this.semanticTopic = semanticTopic;
        this.alertTopic = alertTopic;
        this.groupId = groupId;
    }

    /** Pure function from one semantic record to the alerts it implies. */
    public static List<Alert> alertsFrom(byte[] jsonLd) {
        Model model = ModelFactory.createDefaultModel();
        RDFParser.fromString(new String(jsonLd, StandardCharsets.UTF_8), Lang.JSONLD).parse(model);

        Resource replenishTask = model.createResource(MSWS + "ReplenishTask");
        Property drawer = model.createProperty(MSWS + "hasDrawerID");
        Property with = model.createProperty(MSWS + "replenishWith");
        Property waitsFor = model.createProperty(MSWS + "waitsForTask");
        Property assignedTo = model.createProperty("https://ontology.ai4work.eu/sws#assignedTo");

        List<Alert> alerts = new ArrayList<>();
        for (Resource task : model.listSubjectsWithProperty(RDF.type, replenishTask).toList()) {
            Statement d = task.getProperty(drawer);
            Statement w = task.getProperty(with);
            Resource blocked = model.listSubjectsWithProperty(waitsFor, task).nextOptional().orElse(null);
            Statement op = blocked == null ? null : blocked.getProperty(assignedTo);
            alerts.add(new Alert(task.getURI(),
                    d == null ? -1 : d.getInt(),
                    w == null ? null : w.getResource().getURI(),
                    blocked == null ? null : blocked.getURI(),
                    op == null ? null : op.getResource().getURI()));
        }
        return alerts;
    }

    @Override
    public void run() {
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        c.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);

        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(c);
             KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(p)) {
            consumer.subscribe(List.of(semanticTopic), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    if (!partitions.isEmpty()) {
                        // Start from the current end: only events produced from now on.
                        consumer.seekToEnd(partitions);
                        partitions.forEach(consumer::position);
                        assigned.countDown();
                    }
                }
            });
            while (running.get()) {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(500))) {
                    for (Alert alert : alertsFrom(record.value())) {
                        ObjectNode json = JSON.valueToTree(alert);
                        json.put("sourceOntologyVersion", KafkaHarness.header(record, "ai4work.ontology.version"));
                        producer.send(new ProducerRecord<>(alertTopic, alert.task().getBytes(StandardCharsets.UTF_8),
                                JSON.writeValueAsBytes(json)));
                    }
                }
                consumer.commitSync();
            }
        } catch (Exception e) {
            if (running.get()) {
                throw new IllegalStateException("Reference consumer failed", e);
            }
        }
    }

    /** Blocks until the consumer owns partitions, so nothing produced afterwards is missed. */
    public boolean awaitAssignment(Duration timeout) throws InterruptedException {
        return assigned.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    public void stop() {
        running.set(false);
    }
}
