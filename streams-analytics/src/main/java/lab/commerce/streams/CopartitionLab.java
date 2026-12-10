package lab.commerce.streams;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.state.Stores;

public final class CopartitionLab {
    private static final String BROKERS = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");

    private CopartitionLab() {}

    public static void main(String[] args) throws Exception {
        String id = "lab-join-" + UUID.randomUUID();
        String orders = id + "-orders";
        String payments = id + "-payments";
        String result = id + "-result";
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKERS,
                     "request.timeout.ms", 5000, "default.api.timeout.ms", 10000))) {
            admin.createTopics(List.of(topic(orders, 3), topic(payments, 2), topic(result, 3)))
                    .all().get(10, TimeUnit.SECONDS);

            try {
                requireCopartitioned(admin, orders, payments);
                throw new IllegalStateException("Expected partition-count preflight rejection");
            } catch (IllegalArgumentException expected) {
                System.out.println(expected.getMessage());
            }

            // No records have been written yet. Expanding this fresh fixture cannot strand historical keys.
            admin.createPartitions(Map.of(payments, NewPartitions.increaseTo(3))).all().get(10, TimeUnit.SECONDS);
            long metadataDeadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (true) {
                try {
                    requireCopartitioned(admin, orders, payments);
                    break;
                } catch (IllegalArgumentException pending) {
                    if (System.nanoTime() >= metadataDeadline) {
                        throw pending;
                    }
                    Thread.sleep(250);
                }
            }
            var running = new CompletableFuture<Void>();
            try (var repaired = new KafkaStreams(topology(orders, payments, result), config(id))) {
                repaired.setUncaughtExceptionHandler(failure -> {
                    running.completeExceptionally(failure);
                    return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
                });
                repaired.setStateListener((state, previous) -> {
                    if (state == KafkaStreams.State.RUNNING) {
                        running.complete(null);
                    }
                });
                repaired.start();
                running.get(30, TimeUnit.SECONDS);
                verifyJoin(admin, id, orders, payments, result);
            }
        }
    }

    private static void requireCopartitioned(Admin admin, String orders, String payments) throws Exception {
        var topics = admin.describeTopics(List.of(orders, payments)).allTopicNames().get(10, TimeUnit.SECONDS);
        int left = topics.get(orders).partitions().size();
        int right = topics.get(payments).partitions().size();
        if (left != right) {
            throw new IllegalArgumentException("Join preflight rejected broker partition counts " + left + " vs " + right);
        }
    }
    private static void verifyJoin(Admin admin, String group, String orders, String payments, String result) throws Exception {
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", BROKERS, "max.block.ms", 10000),
                     new StringSerializer(), new StringSerializer());
             var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", BROKERS,
                     "enable.auto.commit", false, "auto.offset.reset", "earliest", "isolation.level", "read_committed"),
                     new StringDeserializer(), new StringDeserializer())) {
            String splitKey = "split-order";
            long splitLeft = producer.send(new ProducerRecord<>(orders, 0, splitKey, "created"))
                    .get(10, TimeUnit.SECONDS).offset();
            long splitRight = producer.send(new ProducerRecord<>(payments, 1, splitKey, "paid"))
                    .get(10, TimeUnit.SECONDS).offset();
            waitForInputCommit(admin, group, Map.of(new TopicPartition(orders, 0), splitLeft,
                    new TopicPartition(payments, 1), splitRight));
            reader.assign(java.util.stream.IntStream.range(0, 3)
                    .mapToObj(partition -> new TopicPartition(result, partition)).toList());
            require(reader.endOffsets(reader.assignment(), Duration.ofSeconds(5)).values().stream()
                    .allMatch(offset -> offset == 0), "Split key must not produce a join");
            System.out.println("Equal partition counts but split key produced no join after both input commits");

            String key = "order-19";
            int left = producer.send(new ProducerRecord<>(orders, key, "created"))
                    .get(10, TimeUnit.SECONDS).partition();
            int right = producer.send(new ProducerRecord<>(payments, key, "paid"))
                    .get(10, TimeUnit.SECONDS).partition();
            require(left == right, "Producers did not route the same key into the same partition");
            reader.assign(List.of(new TopicPartition(result, left)));
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline) {
                for (var record : reader.poll(Duration.ofMillis(250))) {
                    require(record.key().equals(key) && record.value().equals("created:paid"), "Wrong join output");
                    System.out.printf("After 3 vs 3 alignment: key routed to partition %d on both sides, joined value=%s%n",
                            left, record.value());
                    return;
                }
            }
            throw new IllegalStateException("No committed join result");
        }
    }

    private static void waitForInputCommit(Admin admin, String group, Map<TopicPartition, Long> expected)
            throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        do {
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS);
            if (expected.entrySet().stream().allMatch(entry -> committed.containsKey(entry.getKey())
                    && committed.get(entry.getKey()).offset() > entry.getValue())) {
                return;
            }
            Thread.sleep(250);
        } while (System.nanoTime() < deadline);
        throw new IllegalStateException("Split-key records were not committed");
    }

    private static Topology topology(String orders, String payments, String result) {
        var builder = new StreamsBuilder();
        var text = Serdes.String();
        var left = builder.stream(orders, Consumed.with(text, text));
        var right = builder.stream(payments, Consumed.with(text, text));
        var size = Duration.ofSeconds(10);
        var grace = Duration.ofSeconds(2);
        var stores = StreamJoined.<String, String, String>with(
                Stores.inMemoryWindowStore("orders", size.plus(grace), size, true),
                Stores.inMemoryWindowStore("payments", size.plus(grace), size, true))
                .withKeySerde(text).withValueSerde(text).withOtherValueSerde(text);
        left.join(right, (order, payment) -> order + ":" + payment,
                        JoinWindows.ofTimeDifferenceAndGrace(Duration.ofSeconds(5), grace), stores)
                .to(result, Produced.with(text, text));
        return builder.build();
    }

    private static NewTopic topic(String name, int partitions) {
        return new NewTopic(name, partitions, (short) 1).configs(Map.of("retention.ms", "3600000"));
    }

    private static Properties config(String id) {
        var config = new Properties();
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BROKERS);
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, id);
        config.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        config.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        return config;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
