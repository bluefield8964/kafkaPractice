package lab.commerce.kafka;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

final class ConsumerFetchLab {
    static void run() throws Exception {
        String bootstrap = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");
        String topic = "lab.fetch." + UUID.randomUUID();
        var partitions = List.of(new TopicPartition(topic, 0), new TopicPartition(topic, 1));
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1))).all().get(10, TimeUnit.SECONDS);
            try {
                try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap, "linger.ms", 0),
                        new StringSerializer(), new StringSerializer())) {
                    for (var partition : partitions) {
                        for (int i = 0; i < 4; i++) {
                            producer.send(new ProducerRecord<>(topic, partition.partition(), null, "x".repeat(1024)))
                                    .get(10, TimeUnit.SECONDS);
                        }
                    }
                }
                var fast = fetch(bootstrap, partitions, 1, 700, 65536, 65536, 1);
                var delayed = fetch(bootstrap, partitions, 16384, 700, 65536, 65536, 8);
                var perPartition = fetch(bootstrap, partitions, 1, 700, 65536, 1500, 8);
                var overall = fetch(bootstrap, partitions, 1, 700, 1500, 65536, 8);
                var oversizedFirst = fetch(bootstrap, partitions, 1, 700, 700, 700, 8);
                if (fast.records() != 1 || fast.bytes() < 8000 || delayed.firstMillis() < 550
                        || delayed.records() != 8 || delayed.firstMillis() - fast.firstMillis() < 350
                        || perPartition.bytes() < 2000 || perPartition.bytes() > 3000
                        || overall.bytes() < 1000 || overall.bytes() > 1500
                        || oversizedFirst.bytes() <= 700) {
                    throw new IllegalStateException("Unexpected fetch contrast: "
                            + List.of(fast, delayed, perPartition, overall, oversizedFirst));
                }
                System.out.printf("fetch: fast=%s delayed=%s perPartition=%s overall=%s oversizedFirst=%s%n",
                        fast, delayed, perPartition, overall, oversizedFirst);
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static Sample fetch(String bootstrap, List<TopicPartition> partitions,
                                int minBytes, int waitMs, int totalByt  es, int partitionBytes, int maxPoll) {
        var config = new HashMap<String, Object>(Map.of("bootstrap.servers", bootstrap,
                "enable.auto.commit", false, "fetch.min.bytes", minBytes, "fetch.max.wait.ms", waitMs,
                "fetch.max.bytes", totalBytes, "max.partition.fetch.bytes", partitionBytes,
                "max.poll.records", maxPoll));
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.partitionsFor(partitions.getFirst().topic(), Duration.ofSeconds(10));
            consumer.assign(partitions);
            partitions.forEach(partition -> consumer.seek(partition, 0));
            long start = System.nanoTime();
            long deadline = start + Duration.ofSeconds(10).toNanos();
            long firstMillis = -1;
            int firstRecords = 0;
            int consumed = 0;
            while (consumed < 8 && System.nanoTime() < deadline) {
                int count = consumer.poll(Duration.ofMillis(200)).count();
                if (count > 0 && firstMillis < 0) {
                    firstMillis = Duration.ofNanos(System.nanoTime() - start).toMillis();
                    firstRecords = count;
                }
                consumed += count;
            }
            if (consumed != 8) {
                throw new IllegalStateException("Fetch did not drain all eight records");
            }
            // Drain completed fetch bookkeeping after the last records reach the application.
            consumer.poll(Duration.ofMillis(100));
            long bytes = consumer.metrics().entrySet().stream()
                    .filter(metric -> metric.getKey().group().equals("consumer-fetch-manager-metrics")
                            && metric.getKey().name().equals("fetch-size-max"))
                    .mapToLong(metric -> ((Number) metric.getValue().metricValue()).longValue())
                    .findFirst().orElseThrow();
            return new Sample(firstMillis, firstRecords, bytes);
        }
    }

    private record Sample(long firstMillis, int records, long bytes) {}
}
