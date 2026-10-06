/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.e2e;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Thin Kafka client for the end-to-end suite.
 *
 * <p>Outputs are correlated to inputs through the pipeline's own provenance
 * headers ({@code ai4work.source.topic/.partition/.offset}, spec §4.3), so
 * every assertion is about the exact record a test produced — never "the
 * latest message on the topic" — and tests are independent of whatever else
 * the topics already hold.
 */
final class KafkaHarness implements AutoCloseable {

    static final String SOURCE_TOPIC_HEADER = "ai4work.source.topic";
    static final String SOURCE_PARTITION_HEADER = "ai4work.source.partition";
    static final String SOURCE_OFFSET_HEADER = "ai4work.source.offset";

    private final String bootstrap;
    private final KafkaProducer<byte[], byte[]> producer;

    KafkaHarness(String bootstrap) {
        this.bootstrap = bootstrap;
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        this.producer = new KafkaProducer<>(p);
    }

    RecordMetadata send(String topic, byte[] key, byte[] value) {
        return send(topic, key, value, new RecordHeaders());
    }

    RecordMetadata send(String topic, byte[] key, byte[] value, Headers headers) {
        try {
            return producer.send(new ProducerRecord<>(topic, null, key, value, headers)).get();
        } catch (Exception e) {
            throw new IllegalStateException("Cannot produce to " + topic, e);
        }
    }

    KafkaConsumer<byte[], byte[]> consumer() {
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        c.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1000);
        return new KafkaConsumer<>(c);
    }

    /** Current end offsets of every partition — the point from which a test reads its outputs. */
    Map<TopicPartition, Long> endOffsets(String topic) {
        try (KafkaConsumer<byte[], byte[]> consumer = consumer()) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic, Duration.ofSeconds(30)).stream()
                    .map(info -> new TopicPartition(topic, info.partition())).toList();
            return new HashMap<>(consumer.endOffsets(partitions, Duration.ofSeconds(30)));
        }
    }

    /** Reads {@code topic} from {@code from} until {@code done} holds for what was read, or times out. */
    List<ConsumerRecord<byte[], byte[]>> readUntil(String topic, Map<TopicPartition, Long> from,
                                                   Predicate<List<ConsumerRecord<byte[], byte[]>>> done,
                                                   Duration timeout) {
        List<ConsumerRecord<byte[], byte[]>> read = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = consumer()) {
            consumer.assign(from.keySet());
            from.forEach(consumer::seek);
            Instant deadline = Instant.now().plus(timeout);
            while (Instant.now().isBefore(deadline)) {
                consumer.poll(Duration.ofMillis(500)).forEach(read::add);
                if (done.test(read)) {
                    return read;
                }
            }
        }
        return read;
    }

    /** The output record the pipeline produced for the source record at {@code source}, if any. */
    Optional<ConsumerRecord<byte[], byte[]>> outputFor(String outputTopic, Map<TopicPartition, Long> from,
                                                       RecordMetadata source, Duration timeout) {
        Predicate<ConsumerRecord<byte[], byte[]>> matches = r -> isOutputOf(r, source);
        return readUntil(outputTopic, from, read -> read.stream().anyMatch(matches), timeout)
                .stream().filter(matches).findFirst();
    }

    static boolean isOutputOf(ConsumerRecord<byte[], byte[]> record, RecordMetadata source) {
        return source.topic().equals(header(record, SOURCE_TOPIC_HEADER))
                && Integer.toString(source.partition()).equals(header(record, SOURCE_PARTITION_HEADER))
                && Long.toString(source.offset()).equals(header(record, SOURCE_OFFSET_HEADER));
    }

    static String header(ConsumerRecord<byte[], byte[]> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    static int headerCount(ConsumerRecord<byte[], byte[]> record, String name) {
        int n = 0;
        for (Header ignored : record.headers().headers(name)) {
            n++;
        }
        return n;
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(10));
    }
}
