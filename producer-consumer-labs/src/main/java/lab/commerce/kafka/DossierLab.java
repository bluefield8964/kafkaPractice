package lab.commerce.kafka;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.NoOffsetForPartitionException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Utils;

public final class DossierLab {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final String BROKERS = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");

    public static void run() throws Exception {
        String topic = "lab.dossier." + UUID.randomUUID();
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKERS, "request.timeout.ms", 5000, "default.api.timeout.ms", 10000))) {
            admin.createTopics(List.of(new NewTopic(topic, 8, (short) 1)
                    .configs(Map.of("retention.ms", "3600000", "retention.bytes", "1048576"))))
                    .all().get(10, TimeUnit.SECONDS);
            String key = movingKey();
            var before = publish(topic, key, "before", 8);
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(16))).all().get(10, TimeUnit.SECONDS);
            // Use a fresh producer so stale topic metadata cannot mask the routing change.
            var after = publish(topic, key, "after", 16);
            require(before.partition() != after.partition(), "Expected the key to move");
            checkReset(topic, after.partition(), after.offset());
            System.out.printf("Same key %s: partition %d -> %d; old and new records read independently%n",
                    key, before.partition(), after.partition());
            checkRecord(topic, before.partition(), before.offset(), "before");
            checkRecord(topic, after.partition(), after.offset(), "after");
            checkVersionGap(topic, key);
            checkExpiredOffset(admin, topic, after.partition(), after.offset());
            checkContiguousCommit(topic);
            checkParallelPartitionCommit(admin, topic);
            checkBoundedBackfill(admin, topic, null);
        }
    }

    private static void checkVersionGap(String topic, String key) throws Exception {
        var ahead = publish(topic, key, "3", 16);
        var missing = publish(topic, key, "2", 16);
        var duplicate = publish(topic, key, "3", 16);
        var partition = new TopicPartition(topic, ahead.partition());
        var applied = new java.util.ArrayList<Integer>();
        var pending = new java.util.TreeSet<Integer>();
        int current = 1;
        try (var consumer = consumer(topic + ".versions", "none")) {
            consumer.assign(List.of(partition));
            consumer.seek(partition, ahead.offset());
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (consumer.position(partition, TIMEOUT) <= duplicate.offset() && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    int version = Integer.parseInt(record.value());
                    if (version > current) {
                        pending.add(version);
                    }
                    // A later version waits for the gap, even when Kafka delivers it first.
                    while (pending.remove(current + 1)) {
                        applied.add(++current);
                    }
                    if (record.offset() == ahead.offset()) {
                        require(current == 1 && pending.contains(3), "Version 3 must wait for version 2");
                    }
                }
            }
            require(consumer.position(partition, TIMEOUT) > duplicate.offset() &&
                    missing.partition() == ahead.partition() && applied.equals(List.of(2, 3)),
                    "Expected exactly one ordered application of versions 2 and 3: " + applied);
        }
        System.out.println("Received versions 3, 2, 3; applied versions 2, 3 once");
    }

    private static void checkExpiredOffset(Admin admin, String topic, int partition, long offset) throws Exception {
        var tp = new TopicPartition(topic, partition);
        var committed = Map.of(tp, new OffsetAndMetadata(offset));
        for (String reset : List.of("earliest", "latest", "none")) {
            try (var consumer = consumer(topic + ".expired." + reset, reset)) {
                consumer.assign(List.of(tp));
                consumer.commitSync(committed, TIMEOUT);
            }
        }
        // Advance the log start on this run's synthetic topic to model the effect of retention.
        admin.deleteRecords(Map.of(tp, RecordsToDelete.beforeOffset(offset + 1)))
                .all().get(10, TimeUnit.SECONDS);
        for (String reset : List.of("earliest", "latest", "none")) {
            try (var consumer = consumer(topic + ".expired." + reset, reset)) {
                consumer.assign(List.of(tp));
                long start = consumer.beginningOffsets(List.of(tp), TIMEOUT).get(tp);
                long end = consumer.endOffsets(List.of(tp), TIMEOUT).get(tp);
                require(offset < start && start < end, "Expected a stale commit and surviving records");
                require(OffsetHealth.classify(offset, start, end, 0) == OffsetHealth.Status.EXPIRED,
                        "Expired commit must trigger a retention alert");
                require(OffsetHealth.classify(start, start, end, 0) == OffsetHealth.Status.LOW_HEADROOM,
                        "Backlog at the log start must trigger a retention alert");
                require(OffsetHealth.classify(end, start, end, 0) == OffsetHealth.Status.HEALTHY,
                        "Consumer at the end is caught up");
                long deadline = System.nanoTime() + TIMEOUT.toNanos();
                boolean verified = false;
                while (!verified && System.nanoTime() < deadline) {
                    try {
                        var records = consumer.poll(Duration.ofMillis(250));
                        verified = switch (reset) {
                            case "earliest" -> !records.isEmpty() && records.iterator().next().offset() == start;
                            case "latest" -> records.isEmpty() && consumer.position(tp, TIMEOUT) == end;
                            default -> false;
                        };
                    } catch (OffsetOutOfRangeException failure) {
                        if (!reset.equals("none")) {
                            throw failure;
                        }
                        verified = true;
                    }
                }
                require(verified, "Unexpected reset policy result: " + reset);
                System.out.printf("Expired offset %d, log start %d, end %d: %s verified%n", offset, start, end, reset);
            }
        }
    }

    static void runDurableBackfill() throws Exception {
        Class.forName("com.mysql.cj.jdbc.Driver");
        String topic = "lab.dossier.backfill." + UUID.randomUUID();
        String port = System.getenv().getOrDefault("MYSQL_PORT", "13306");
        String url = System.getenv().getOrDefault("LAB_JDBC_URL", "jdbc:mysql://127.0.0.1:" + port
                + "/shop?allowPublicKeyRetrieval=true&sslMode=DISABLED&connectTimeout=3000&socketTimeout=4000");
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKERS));
             var database = java.sql.DriverManager.getConnection(url, "commerce",
                     System.getenv().getOrDefault("LAB_MYSQL_APP_PASSWORD", "commerce-lab"))) {
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1)
                    .configs(Map.of("retention.ms", "3600000")))).all().get(10, TimeUnit.SECONDS);
            var fence = checkBoundedBackfill(admin, topic, database);
            try (var query = database.prepareStatement("""
                    SELECT source_partition, source_offset, payload FROM lab_backfill_projection
                    WHERE source_topic = ? ORDER BY source_partition
                    """)) {
                query.setString(1, topic);
                try (var rows = query.executeQuery()) {
                    for (int partition = 0; partition < 2; partition++) {
                        require(rows.next() && rows.getInt(1) == partition && rows.getLong(2) == 0
                                        && "backfill".equals(rows.getString(3)), "Incomplete or incorrect backfill projection");
                    }
                    require(!rows.next(), "Unexpected rows in the backfill projection");
                }
            }
            System.out.println("Two replays produced exactly two durable MySQL rows, with no live records or duplicates");
            resumeLiveAfterBackfill(admin, topic, fence, database);
        }
    }

    private static Map<TopicPartition, Long> checkBoundedBackfill(Admin admin, String topic, java.sql.Connection database) throws Exception {
        var partitions = List.of(new TopicPartition(topic, 0), new TopicPartition(topic, 1));
        String group = topic + ".backfill";
        var expected = new java.util.HashMap<TopicPartition, Long>();
        Map<TopicPartition, Long> fence;
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", BROKERS, "max.block.ms", 10000),
                     new StringSerializer(), new StringSerializer());
             var replay = consumer(group, "none")) {
            for (var partition : partitions) {
                var record = producer.send(new ProducerRecord<>(topic, partition.partition(), null, "backfill"))
                        .get(10, TimeUnit.SECONDS);
                expected.put(partition, record.offset());
            }
            replay.assign(partitions);
            var start = replay.beginningOffsets(partitions, TIMEOUT);
            fence = replay.endOffsets(partitions, TIMEOUT);
            for (var partition : partitions) {
                long from = expected.get(partition);
                require(from >= start.get(partition) && from < fence.get(partition), "Invalid replay start");
                producer.send(new ProducerRecord<>(topic, partition.partition(), null, "live-after-fence"))
                        .get(10, TimeUnit.SECONDS);
            }

            int passes = database == null ? 1 : 2;
            for (int pass = 0; pass < passes; pass++) {
                replay.resume(partitions);
                expected.forEach(replay::seek);
                copyBackfill(replay, expected, fence, database);
            }
        }
        var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
        require(offsets.isEmpty(), "Read-only replay unexpectedly committed offsets");
        System.out.println("Bounded backfill accepted both historical records, excluded live records, and committed no offsets");
        return fence;
    }

    private static void resumeLiveAfterBackfill(Admin admin, String topic, Map<TopicPartition, Long> fence,
                                                java.sql.Connection database) throws Exception {
        String group = topic + ".live";
        var checkpoints = new java.util.HashMap<TopicPartition, OffsetAndMetadata>();
        fence.forEach((partition, offset) -> checkpoints.put(partition, new OffsetAndMetadata(offset)));
        // The new group is initialized only after the historical rows have been reconciled.
        try (var initializer = consumer(group, "none")) {
            initializer.assign(fence.keySet());
            initializer.commitSync(checkpoints, TIMEOUT);
        }

        var first = writeLiveBatch(group, fence, database, false);
        var interrupted = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
        require(fence.entrySet().stream().allMatch(entry -> interrupted.containsKey(entry.getKey())
                        && interrupted.get(entry.getKey()).offset() == entry.getValue()),
                "Kafka checkpoint advanced before the live batch was committed");

        var retried = writeLiveBatch(group, fence, database, true);
        require(first.equals(retried), "Restart did not read the same range");
        var broker = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
        require(retried.entrySet().stream().allMatch(entry -> broker.containsKey(entry.getKey())
                        && broker.get(entry.getKey()).offset() == entry.getValue().offset()),
                "Live offsets were not durably committed");

        try (var query = database.prepareStatement("""
                SELECT COUNT(*), SUM(payload = 'live-after-fence')
                FROM lab_backfill_projection WHERE source_topic = ?
                """)) {
            query.setString(1, topic);
            try (var rows = query.executeQuery()) {
                require(rows.next() && rows.getInt(1) == 4 && rows.getInt(2) == 2,
                        "Backfill and live projection did not reconcile");
            }
        }
        System.out.println("New live group replayed both rows after closing before commit; MySQL deduplicated and next offsets were committed");
    }

    private static Map<TopicPartition, OffsetAndMetadata> writeLiveBatch(
            String group, Map<TopicPartition, Long> fence,
            java.sql.Connection database, boolean commit) throws Exception {
        try (var live = consumer(group, "none")) {
            live.assign(fence.keySet());
            var next = new java.util.HashMap<TopicPartition, OffsetAndMetadata>();
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (next.size() < fence.size() && System.nanoTime() < deadline) {
                for (var record : live.poll(Duration.ofMillis(250))) {
                    var partition = new TopicPartition(record.topic(), record.partition());
                    require(record.offset() == fence.get(partition) && "live-after-fence".equals(record.value())
                                    && !next.containsKey(partition), "Unexpected record at backfill handoff");
                    saveBackfillRow(database, record);
                    next.put(partition, new OffsetAndMetadata(record.offset() + 1));
                }
            }
            require(next.size() == fence.size(), "Live group did not resume all partitions");
            if (commit) {
                live.commitSync(next, TIMEOUT);
            }
            return next;
        }
    }

    private static void copyBackfill(KafkaConsumer<String, String> replay, Map<TopicPartition, Long> expected,
                                     Map<TopicPartition, Long> fence, java.sql.Connection database) throws Exception {
        var partitions = expected.keySet();
        var copied = new java.util.HashMap<TopicPartition, Long>();
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!replay.assignment().equals(replay.paused()) && System.nanoTime() < deadline) {
            for (var record : replay.poll(Duration.ofMillis(250))) {
                var partition = new TopicPartition(record.topic(), record.partition());
                if (record.offset() < fence.get(partition)) {
                    require("backfill".equals(record.value()) && copied.putIfAbsent(partition, record.offset()) == null,
                            "Unexpected or duplicate backfill record");
                    if (database != null) { saveBackfillRow(database, record); }
                }
            }
            for (var partition : partitions) {
                if (!replay.paused().contains(partition) && replay.position(partition, TIMEOUT) >= fence.get(partition)) {
                    replay.pause(List.of(partition));
                }
            }
        }
        require(copied.equals(expected) && replay.paused().size() == partitions.size(),
                "Backfill did not stop at all partition fences");
    }

    private static void saveBackfillRow(java.sql.Connection database,
                                        org.apache.kafka.clients.consumer.ConsumerRecord<String, String> record) throws Exception {
        try (var insert = database.prepareStatement("""
                INSERT INTO lab_backfill_projection (source_topic, source_partition, source_offset, payload)
                VALUES (?, ?, ?, ?) ON DUPLICATE KEY UPDATE source_offset = source_offset
                """)) {
            insert.setString(1, record.topic());
            insert.setInt(2, record.partition());
            insert.setLong(3, record.offset());
            insert.setString(4, record.value());
            insert.executeUpdate();
        }
    }

    private static void checkContiguousCommit(String topic) throws Exception {
        var partition = new TopicPartition(topic, 0);
        String group = topic + ".contiguous";
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", BROKERS, "max.block.ms", 10000),
                new StringSerializer(), new StringSerializer())) {
            for (int example = 100; example <= 103; example++) {
                producer.send(new ProducerRecord<>(topic, partition.partition(), null, Integer.toString(example)))
                        .get(10, TimeUnit.SECONDS);
            }
        }

        // Record labels are 100-103; Kafka offsets come from the consumed records.
        long blockedOffset;
        long lastOffset;
        var completed = new java.util.TreeSet<Long>();
        try (var consumer = consumer(group, "earliest")) {
            consumer.assign(List.of(partition));
            var batch = fetch(consumer, 4);
            require(batch.stream().map(record -> record.value()).toList().equals(List.of("100", "101", "102", "103")),
                    "Unexpected contiguous-commit fixture");
            blockedOffset = batch.get(1).offset();
            lastOffset = batch.get(3).offset();
            completed.add(batch.get(0).offset());
            completed.add(batch.get(2).offset());
            completed.add(lastOffset);
            long next = batch.get(0).offset();
            while (completed.remove(next)) {
                next++;
            }
            require(next == blockedOffset, "Commit must stop at the first failure");
            consumer.commitSync(Map.of(partition, new OffsetAndMetadata(next)), TIMEOUT);
        }
        try (var consumer = consumer(group, "none")) {
            consumer.assign(List.of(partition));
            var replay = fetch(consumer, 3);
            require(replay.get(0).offset() == blockedOffset &&
                    replay.stream().map(record -> record.value()).toList().equals(List.of("101", "102", "103")),
                    "Expected the failed record and later completed records to replay");
            for (var record : replay) {
                completed.add(record.offset());
            }
            long next = blockedOffset;
            while (completed.remove(next)) {
                next++;
            }
            require(next == lastOffset + 1, "Completing the gap must advance through the suffix");
            consumer.commitSync(Map.of(partition, new OffsetAndMetadata(next)), TIMEOUT);
            System.out.println("Commit stopped at failed 101; restart replayed 101-103; final commit passed 103");
        }
    }

    private static void checkParallelPartitionCommit(Admin admin, String topic) throws Exception {
        var blocked = new TopicPartition(topic, 2);
        var healthy = new TopicPartition(topic, 3);
        var partitions = List.of(blocked, healthy);
        String group = topic + ".parallel";
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", BROKERS),
                     new StringSerializer(), new StringSerializer());
             var consumer = consumer(group, "earliest");
             var workers = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            for (var partition : partitions) {
                for (String value : List.of("first", "middle", "last")) {
                    producer.send(new ProducerRecord<>(topic, partition.partition(), null, value))
                            .get(10, TimeUnit.SECONDS);
                }
            }
            consumer.assign(partitions);
            var records = fetch(consumer, 6);
            var work = new java.util.HashMap<TopicPartition, java.util.concurrent.Future<Long>>();
            for (var partition : partitions) {
                var batch = records.stream().filter(record -> record.partition() == partition.partition()).toList();
                require(batch.stream().map(record -> record.value()).toList().equals(List.of("first", "middle", "last")),
                        "Unexpected parallel fixture");
                work.put(partition, workers.submit(() -> {
                    var completed = new java.util.HashSet<Long>();
                    for (var record : batch) {
                        if (!partition.equals(blocked) || !"middle".equals(record.value())) {
                            completed.add(record.offset());
                        }
                    }
                    long next = batch.getFirst().offset();
                    while (completed.remove(next)) {
                        next++;
                    }
                    return next;
                }));
            }
            var checkpoints = new java.util.HashMap<TopicPartition, OffsetAndMetadata>();
            for (var partition : partitions) {
                checkpoints.put(partition, new OffsetAndMetadata(work.get(partition).get(5, TimeUnit.SECONDS)));
            }
            consumer.commitSync(checkpoints, TIMEOUT);
        }

        var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                .get(10, TimeUnit.SECONDS);
        require(committed.get(blocked).offset() == 1 && committed.get(healthy).offset() == 3,
                "Broker did not preserve independent partition checkpoints");
        try (var restarted = consumer(group, "none")) {
            restarted.assign(partitions);
            var replay = fetch(restarted, 2);
            require(replay.stream().allMatch(record -> record.partition() == blocked.partition())
                            && replay.stream().map(record -> record.value()).toList().equals(List.of("middle", "last")),
                    "Restart did not replay exactly the blocked partition suffix");
            restarted.commitSync(Map.of(blocked, new OffsetAndMetadata(3)), TIMEOUT);
        }
        var recovered = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                .get(10, TimeUnit.SECONDS);
        require(partitions.stream().allMatch(partition -> recovered.get(partition).offset() == 3),
                "Both partitions must be caught up after replay");
        System.out.println("Parallel workers committed next offsets 1 and 3; restart replayed only the blocked suffix");
    }

    private static List<org.apache.kafka.clients.consumer.ConsumerRecord<String, String>> fetch(
            KafkaConsumer<String, String> consumer, int count) {
        var records = new java.util.ArrayList<org.apache.kafka.clients.consumer.ConsumerRecord<String, String>>();
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (records.size() < count && System.nanoTime() < deadline) {
            consumer.poll(Duration.ofMillis(250)).forEach(records::add);
        }
        require(records.size() == count, "Expected " + count + " Kafka records, got " + records.size());
        return records;
    }

    private static String movingKey() {
        for (int index = 0; ; index++) {
            String key = "order-" + index;
            int hash = Utils.toPositive(Utils.murmur2(key.getBytes(StandardCharsets.UTF_8)));
            if (hash % 8 != hash % 16) {
                return key;
            }
        }
    }

    private static org.apache.kafka.clients.producer.RecordMetadata publish(
            String topic, String key, String value, int partitions) throws Exception {
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", BROKERS, "max.block.ms", 10000,
                "request.timeout.ms", 5000, "delivery.timeout.ms", 10000), new StringSerializer(), new StringSerializer())) {
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (producer.partitionsFor(topic).size() != partitions) {
                if (System.nanoTime() >= deadline) {
                    throw new IllegalStateException("Expected " + partitions + " partitions");
                }
                Thread.sleep(100);
            }
            return producer.send(new ProducerRecord<>(topic, key, value)).get(10, TimeUnit.SECONDS);
        }
    }

    private static void checkReset(String topic, int partition, long offset) {
        var tp = new TopicPartition(topic, partition);
        String group = topic + ".group";
        try (var consumer = consumer(group, "latest")) {
            consumer.assign(List.of(tp));
            require(consumer.position(tp, TIMEOUT) == offset + 1, "Fresh latest group must start at the end");
            consumer.commitSync(Map.of(tp, new OffsetAndMetadata(offset)), TIMEOUT);
        }
        try (var consumer = consumer(group, "latest")) {
            consumer.assign(List.of(tp));
            require(consumer.position(tp, TIMEOUT) == offset, "A valid commit must take precedence over latest");
        }
        try (var consumer = consumer(group + ".none", "none")) {
            consumer.assign(List.of(tp));
            try {
                consumer.position(tp, TIMEOUT);
                throw new IllegalStateException("Expected missing committed offset");
            } catch (NoOffsetForPartitionException expected) {
                System.out.println("Fresh latest starts at end; valid commit wins; fresh none rejects missing offset");
            }
        }
    }

    private static void checkRecord(String topic, int partition, long offset, String expected) {
        var tp = new TopicPartition(topic, partition);
        try (var consumer = consumer(topic + ".read", "none")) {
            consumer.assign(List.of(tp));
            consumer.seek(tp, offset);
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    if (record.offset() == offset && expected.equals(record.value())) {
                        return;
                    }
                }
            }
            throw new IllegalStateException("Missing record " + expected);
        }
    }

    private static KafkaConsumer<String, String> consumer(String group, String reset) {
        return new KafkaConsumer<>(Map.of("bootstrap.servers", BROKERS, "group.id", group,
                "enable.auto.commit", false, "auto.offset.reset", reset, "request.timeout.ms", 5000, "default.api.timeout.ms", 10000),
                new StringDeserializer(), new StringDeserializer());
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
