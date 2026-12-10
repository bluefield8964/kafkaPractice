package lab.commerce.kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Utils;

final class HotKeyLab {
    private static final int PARTITIONS = 3;
    private static final int RECORDS = 60;

    static void run() throws Exception {
        String bootstrap = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");
        String prefix = "lab.hot-key." + UUID.randomUUID();
        var topics = List.of(prefix + ".balanced", prefix + ".hot");
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(topics.stream().map(topic -> new NewTopic(topic, PARTITIONS, (short) 1)).toList())
                    .all().get(10, TimeUnit.SECONDS);
            try {
                var keys = new String[PARTITIONS];
                var serializer = new StringSerializer();
                for (int i = 0; Arrays.stream(keys).anyMatch(key -> key == null); i++) {
                    String key = "order-" + i;
                    int bucket = Utils.toPositive(Utils.murmur2(serializer.serialize(null, key))) % PARTITIONS;
                    keys[bucket] = key;
                }
                var balanced = loadAndDrain(bootstrap, topics.getFirst(), keys);
                var hot = loadAndDrain(bootstrap, topics.getLast(), new String[]{keys[0]});
                if (!balanced.counts().equals(List.of(20, 20, 20)) || !hot.counts().equals(List.of(60, 0, 0))
                        || hot.elapsedMs() <= balanced.elapsedMs() * 1.5) {
                    throw new IllegalStateException("Unexpected key skew or processing time: " + balanced + " / " + hot);
                }
                System.out.printf("same %d records: balanced %s; hot key %s%n", RECORDS, balanced, hot);
            } finally {
                admin.deleteTopics(topics).all().get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static Result loadAndDrain(String bootstrap, String topic, String[] keys) throws Exception {
        int[] offered = new int[PARTITIONS];
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap),
                new StringSerializer(), new StringSerializer())) {
            for (int index = 0; index < RECORDS; index++) {
                var record = new ProducerRecord<>(topic, keys[index % keys.length], Integer.toString(index));
                int partition = producer.send(record).get(10, TimeUnit.SECONDS).partition();
                offered[partition]++;
            }
        }

        var ready = new CountDownLatch(PARTITIONS);
        var start = new CountDownLatch(1);
        var jobs = new ArrayList<Future<Integer>>();
        try (var workers = Executors.newFixedThreadPool(PARTITIONS)) {
            for (int id = 0; id < PARTITIONS; id++) {
                int expected = offered[id];
                var partition = new TopicPartition(topic, id);
                jobs.add(workers.submit(() -> drain(bootstrap, partition, expected, ready, start)));
            }
            try {
                if (!ready.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Consumers did not prepare for " + topic);
                }
                long startedAt = System.nanoTime();
                start.countDown();
                var counts = new ArrayList<Integer>();
                for (var job : jobs) {
                    counts.add(job.get(10, TimeUnit.SECONDS));
                }
                return new Result(List.copyOf(counts), Duration.ofNanos(System.nanoTime() - startedAt).toMillis());
            } finally {
                start.countDown();
                jobs.forEach(job -> job.cancel(true));
            }
        }
    }

    private static int drain(String bootstrap, TopicPartition partition, int expected,
                             CountDownLatch ready, CountDownLatch start) throws Exception {
        try (var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap, "enable.auto.commit", false),
                new StringDeserializer(), new StringDeserializer())) {
            consumer.partitionsFor(partition.topic(), Duration.ofSeconds(5));
            if (consumer.endOffsets(List.of(partition), Duration.ofSeconds(5)).get(partition) != expected) {
                throw new IllegalStateException("Broker log end disagrees with producer ACKs");
            }
            consumer.assign(List.of(partition));
            consumer.seek(partition, 0);
            ready.countDown();
            if (!start.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Drain phase did not start");
            }
            int processed = 0;
            long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
            while (processed < expected && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    if (record.offset() != processed) {
                        throw new IllegalStateException("Partition order changed");
                    }
                    Thread.sleep(30);
                    processed++;
                }
            }
            if (processed != expected) {
                throw new IllegalStateException("Consumer did not drain " + partition);
            }
            return processed;
        }
    }

    private record Result(List<Integer> counts, long elapsedMs) {}
}
