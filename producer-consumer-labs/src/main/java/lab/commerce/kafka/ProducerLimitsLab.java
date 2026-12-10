package lab.commerce.kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

final class ProducerLimitsLab {
    private static final String BROKERS = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");

    static void run() throws Exception {
        String topic = "lab.producer.limits." + UUID.randomUUID();
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKERS,
                "request.timeout.ms", 5000, "default.api.timeout.ms", 10000))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)
                    .configs(Map.of("max.message.bytes", "4096", "retention.ms", "3600000"))))
                    .all().get(10, TimeUnit.SECONDS);
            try {
                String payload = "x".repeat(8192);
                try (var clientLimited = producer(2048, "client-limited");
                     var brokerLimited = producer(65536, "broker-limited")) {
                    requireTooLarge(clientLimited, topic, payload, "client max.request.size");
                    requireSuccess(clientLimited, topic, "after-client-rejection", 0);
                    requireTooLarge(brokerLimited, topic, payload, "topic max.message.bytes");
                    requireSuccess(brokerLimited, topic, "after-broker-rejection", 1);
                }

                var partition = new TopicPartition(topic, 0);
                try (var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", BROKERS, "enable.auto.commit", false),
                        new StringDeserializer(), new StringDeserializer())) {
                    consumer.assign(List.of(partition));
                    consumer.seek(partition, 0);
                    var seen = new ArrayList<String>();
                    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                    while (seen.size() < 2 && System.nanoTime() < deadline) {
                        consumer.poll(Duration.ofMillis(250)).forEach(record -> seen.add(record.offset() + ":" + record.value()));
                    }
                    if (!seen.equals(List.of("0:after-client-rejection", "1:after-broker-rejection"))
                            || consumer.endOffsets(List.of(partition), Duration.ofSeconds(5)).get(partition) != 2L) {
                        throw new IllegalStateException("Unexpected records after size rejection: " + seen);
                    }
                    System.out.println("Broker log: only the two successful follow-up records at offsets 0 and 1");
                }
                verifyMetadataTimeout(topic + ".absent");
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static void requireSuccess(KafkaProducer<String, String> producer, String topic,
                                       String payload, long expectedOffset) throws Exception {
        var callback = new CompletableFuture<Long>();
        var send = producer.send(new ProducerRecord<>(topic, 0, null, payload), (metadata, error) -> {
            if (error != null) {
                callback.completeExceptionally(error);
            } else {
                callback.complete(metadata.offset());
            }
        });
        if (send.get(10, TimeUnit.SECONDS).offset() != expectedOffset
                || callback.get(10, TimeUnit.SECONDS) != expectedOffset) {
            throw new IllegalStateException("Unexpected success metadata for " + payload);
        }
    }

    private static void verifyMetadataTimeout(String absentTopic) throws Exception {
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", BROKERS,
                     "max.block.ms", 1500, "request.timeout.ms", 3000,
                     "delivery.timeout.ms", 6000, "retry.backoff.ms", 200),
                     new StringSerializer(), new StringSerializer())) {
            var callback = new CompletableFuture<Exception>();
            var send = producer.send(new ProducerRecord<>(absentTopic, "never-enqueued"),
                    (metadata, error) -> callback.complete(error));
            try {
                send.get(10, TimeUnit.SECONDS);
                throw new IllegalStateException("Missing topic returned a successful result");
            } catch (ExecutionException failure) {
                var error = callback.get(10, TimeUnit.SECONDS);
                if (!(error instanceof TimeoutException) || failure.getCause() != error
                        || !error.getMessage().contains("metadata")) {
                    throw failure;
                }
                System.out.println("Metadata wait expired before enqueue: " + error.getMessage());
            }
        }
    }

    private static KafkaProducer<String, String> producer(int maxRequestBytes, String name) {
        var config = new HashMap<String, Object>(Map.of("bootstrap.servers", BROKERS, "client.id", name,
                "acks", "all", "enable.idempotence", true, "max.request.size", maxRequestBytes,
                "compression.type", "none", "retries", 5, "request.timeout.ms", 5000,
                "delivery.timeout.ms", 8000, "max.block.ms", 8000));
        return new KafkaProducer<>(config, new StringSerializer(), new StringSerializer());
    }

    private static void requireTooLarge(KafkaProducer<String, String> producer, String topic,
                                        String payload, String boundary) throws Exception {
        var callback = new CompletableFuture<Exception>();
        Exception failure;
        try {
            producer.send(new ProducerRecord<>(topic, 0, null, payload),
                    (metadata, error) -> callback.complete(error)).get(10, TimeUnit.SECONDS);
            throw new IllegalStateException("Oversized record was acknowledged: " + boundary);
        } catch (ExecutionException wrapped) {
            if (!(wrapped.getCause() instanceof RecordTooLargeException tooLarge)) {
                throw wrapped;
            }
            failure = tooLarge;
        } catch (RecordTooLargeException tooLarge) {
            failure = tooLarge;
        }
        if (callback.get(10, TimeUnit.SECONDS) != failure) {
            throw new IllegalStateException("Send future and callback returned different failures");
        }
        double retries = producer.metrics().entrySet().stream()
                .filter(entry -> entry.getKey().group().equals("producer-metrics")
                        && entry.getKey().name().equals("record-retry-total"))
                .mapToDouble(entry -> ((Number) entry.getValue().metricValue()).doubleValue())
                .findFirst().orElseThrow();
        if (retries != 0) {
            throw new IllegalStateException("Permanent rejection unexpectedly retried: " + retries);
        }
        System.out.printf("%s: %s, retries=%.0f, %s%n",
                boundary, failure.getClass().getSimpleName(), retries, failure.getMessage());
    }
}
