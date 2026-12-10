package lab.commerce.kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

final class ConsumerCommitLab {
    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    static void run() throws Exception {
        String bootstrap = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");
        String topic = "lab.commits." + UUID.randomUUID();
        var partition = new TopicPartition(topic, 0);
        String manual = topic + ".manual";
        String automatic = topic + ".auto";
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
            try {
                try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap),
                        new StringSerializer(), new StringSerializer())) {
                    for (int i = 0; i < 3; i++) {
                        producer.send(new ProducerRecord<>(topic, 0, "order", "event-" + i))
                                .get(15, TimeUnit.SECONDS);
                    }
                }
                try (var consumer = consumer(bootstrap, manual, partition, false)) {
                    fetchAll(consumer, partition);
                    expectOffset(admin, manual, partition, null);
                    // Records 0 and 2 finished, but 1 is pending.
                    consumer.commitSync(Map.of(partition, new OffsetAndMetadata(1)), TIMEOUT);
                    expectOffset(admin, manual, partition, 1L);

                    // Once record 1 completes, the contiguous range ends at record 2.
                    var result = new CompletableFuture<Map<TopicPartition, OffsetAndMetadata>>();
                    consumer.commitAsync(Map.of(partition, new OffsetAndMetadata(3)), (offsets, error) -> {
                        if (error == null) {
                            result.complete(offsets);
                        } else {
                            result.completeExceptionally(error);
                        }
                    });
                    pollUntil(consumer, result::isDone);
                    if (result.get().get(partition).offset() != 3) {
                        throw new IllegalStateException("Unexpected async commit callback offset");
                    }
                    expectOffset(admin, manual, partition, 3L);
                }
                try (var consumer = consumer(bootstrap, automatic, partition, true)) {
                    fetchAll(consumer, partition);
                    // No business work is acknowledged. Further polls let auto-commit save the position.
                    pollUntil(consumer, () -> Long.valueOf(3).equals(committed(admin, automatic, partition)));
                    expectOffset(admin, automatic, partition, 3L);
                }
                System.out.println("Broker offsets: manual unset -> sync 1 -> async 3; auto 3 without processing");
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
            }
        }
    }

    private static KafkaConsumer<String, String> consumer(
            String bootstrap, String group, TopicPartition partition, boolean autoCommit) {
        var config = new Properties();
        config.put("bootstrap.servers", bootstrap);
        config.put("group.id", group);
        config.put("auto.offset.reset", "earliest");
        config.put("enable.auto.commit", autoCommit);
        config.put("auto.commit.interval.ms", 100);
        var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
        consumer.assign(Set.of(partition));
        return consumer;
    }

    private static void fetchAll(KafkaConsumer<String, String> consumer, TopicPartition partition) {
        var offsets = new ArrayList<Long>();
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (offsets.size() < 3 && System.nanoTime() < deadline) {
            consumer.poll(Duration.ofMillis(200)).records(partition).forEach(record -> offsets.add(record.offset()));
        }
        if (!offsets.equals(List.of(0L, 1L, 2L)) || consumer.position(partition, TIMEOUT) != 3) {
            throw new IllegalStateException("Unexpected fetched offsets: " + offsets);
        }
    }

    private static void pollUntil(KafkaConsumer<String, String> consumer, CheckedCondition condition) throws Exception {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!condition.ready()) {
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException("Commit did not complete");
            }
            consumer.poll(Duration.ofMillis(200));
        }
    }

    private static Long committed(Admin admin, String group, TopicPartition partition) throws Exception {
        var offset = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                .get(5, TimeUnit.SECONDS).get(partition);
        return offset == null ? null : offset.offset();
    }

    private static void expectOffset(Admin admin, String group, TopicPartition partition, Long expected) throws Exception {
        Long actual = committed(admin, group, partition);
        if (!java.util.Objects.equals(expected, actual)) {
            throw new IllegalStateException("Expected " + expected + " for " + group + ", got " + actual);
        }
    }

    @FunctionalInterface
    private interface CheckedCondition {
        boolean ready() throws Exception;
    }
}
