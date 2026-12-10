package lab.commerce.kafka;

import java.sql.DriverManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

final class BackpressureLab {
    private static final int CAPACITY = 4;
    private static final int BATCH = 2;
    private static final int COUNT = 32;
    private static final int POLL_LIMIT_MS = 5000;

    static void run(int partitions, String fault) throws Exception {
        String id = UUID.randomUUID().toString();
        String topic = "lab.backpressure." + id;
        String group = topic + ".worker";
        var writers = new HashMap<TopicPartition, PartitionWriter>();
        for (int index = 0; index < partitions; index++) {
            writers.put(new TopicPartition(topic, index), new PartitionWriter(UUID.randomUUID().toString(), "outage".equals(fault) || index == 0 ? fault : "none"));
        }
        String brokers = env("LAB_BOOTSTRAP_SERVERS", "localhost:19092");
        try (var admin = Admin.create(Map.of("bootstrap.servers", brokers, "request.timeout.ms", 5000,
                     "default.api.timeout.ms", 10000));
             var producer = new KafkaProducer<>(Map.of("bootstrap.servers", brokers, "max.block.ms", 10000),
                     new StringSerializer(), new StringSerializer());
             var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", brokers, "group.id", group,
                     "enable.auto.commit", false, "auto.offset.reset", "earliest", "max.poll.records", BATCH,
                     "max.poll.interval.ms", POLL_LIMIT_MS), new StringDeserializer(), new StringDeserializer())) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1).configs(Map.of("retention.ms", "3600000"))))
                    .all().get(10, TimeUnit.SECONDS);
            for (int value = 0; value < COUNT; value++) {
                for (var partition : writers.keySet()) {
                    producer.send(new ProducerRecord<>(topic, partition.partition(), id, Integer.toString(value)))
                            .get(10, TimeUnit.SECONDS);
                }
            }
            try (var lock = "lock".equals(fault) ? blockFirstWrite(writers.get(new TopicPartition(topic, 0))) : null) {
                consume(consumer, writers, lock);
            }
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS);
            for (var entry : writers.entrySet()) {
                var offset = committed.get(entry.getKey());
                require(offset != null && offset.offset() == COUNT, "Committed offset did not match database progress");
                verifyLedger(entry.getValue().runId);
                System.out.printf("Partition %d: database rows=%d, committed next Kafka offset=%d%n",
                        entry.getKey().partition(), COUNT, offset.offset());
            }
        }
    }

    private static void consume(KafkaConsumer<String, String> consumer, Map<TopicPartition, PartitionWriter> writers,
                                java.sql.Connection lock) throws Exception {
        var executor = Executors.newFixedThreadPool(writers.size());
        var futures = new ArrayList<java.util.concurrent.Future<Void>>();
        var active = new AtomicInteger();
        var peakActive = new AtomicInteger();
        for (var writer : writers.values()) {
            futures.add(executor.submit(() -> {
                writeSlowly(writer, active, peakActive);
                return null;
            }));
        }
        try {
            consumer.subscribe(List.of(writers.keySet().iterator().next().topic()));
            int pauses = 0;
            int resumes = 0;
            int pausedPolls = 0;
            long lastPoll = 0;
            long largestGap = 0;
            long started = System.nanoTime();
            boolean outage = writers.values().stream().allMatch(writer -> "outage".equals(writer.fault));
            long deadline = started + Duration.ofSeconds(outage ? 90 : 40).toNanos();
            var blockedWriter = writers.values().stream().filter(writer -> !"none".equals(writer.fault)).findFirst().orElse(null);
            boolean released = false;
            while (writers.values().stream().anyMatch(writer -> writer.completed.get() < COUNT)
                    && System.nanoTime() < deadline) {
                for (var future : futures) {
                    if (future.isDone()) {
                        future.get();
                    }
                }
                if (!outage && blockedWriter != null && !released && (blockedWriter.lockTimeouts.get() > 0 || blockedWriter.disconnected.get())
                        && writers.values().stream().filter(writer -> writer != blockedWriter)
                        .allMatch(writer -> writer.completed.get() >= 2)) {
                    require(blockedWriter.completed.get() == 0, "Blocked partition advanced before the lock was released");
                    var prior = consumer.committed(writers.keySet(), Duration.ofSeconds(2));
                    require(prior.values().stream().allMatch(java.util.Objects::isNull),
                            "A Kafka offset advanced before the bounded write completed");
                    if (lock != null) {
                        lock.rollback();
                    } else {
                        blockedWriter.reconnect.complete(null);
                    }
                    released = true;
                    System.out.printf("MySQL %s fault on partition 0; Kafka offsets unset; other partitions already committed DB rows; lock retries=%d%n",
                            blockedWriter.fault,
                            blockedWriter.lockTimeouts.get());
                }
                for (var partition : consumer.assignment()) {
                    var writer = writers.get(partition);
                    // Any unpaused partition must have room for the entire next poll batch.
                    if (!writer.paused && writer.queue.remainingCapacity() < BATCH) {
                        consumer.pause(List.of(partition));
                        writer.paused = true;
                        pauses++;
                    } else if (writer.paused && writer.queue.remainingCapacity() == CAPACITY) {
                        consumer.resume(List.of(partition));
                        writer.paused = false;
                        resumes++;
                    }
                }
                long now = System.nanoTime();
                if (lastPoll > 0) {
                    largestGap = Math.max(largestGap, now - lastPoll);
                }
                lastPoll = now;
                if (!consumer.paused().isEmpty()) {
                    pausedPolls++;
                }
                if (outage && !released && consumer.paused().size() == writers.size()
                        && writers.values().stream().allMatch(writer -> writer.connectionFailures.get() > 0)) {
                    require(writers.values().stream().allMatch(writer -> writer.completed.get() == 0),
                            "A database write completed during the outage");
                    require(consumer.committed(writers.keySet(), Duration.ofSeconds(2)).values().stream()
                                    .allMatch(java.util.Objects::isNull),
                            "A Kafka offset was committed during the outage");
                    released = true;
                    System.out.println("MySQL outage observed: all partitions paused, zero writes and offsets");
                }
                for (var record : consumer.poll(Duration.ofMillis(80))) {
                    var writer = writers.get(new TopicPartition(record.topic(), record.partition()));
                    require(writer.queue.offer(record), "Poll batch exceeded reserved capacity");
                    writer.highWater = Math.max(writer.highWater, writer.queue.size());
                }
            }
            for (var future : futures) {
                future.get(2, TimeUnit.SECONDS);
            }
            long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            long gap = TimeUnit.NANOSECONDS.toMillis(largestGap);
            require(writers.values().stream().allMatch(writer -> writer.completed.get() == COUNT),
                    "Database did not finish all fixtures");
            int highWater = writers.values().stream().mapToInt(writer -> writer.highWater).max().orElseThrow();
            require(highWater <= CAPACITY && pauses > 0 && resumes > 0 && pausedPolls > 0,
                    "Expected bounded buffering and pause/resume");
            require(elapsed > POLL_LIMIT_MS && gap < POLL_LIMIT_MS,
                    "Expected a slow sink with continued polls within max.poll.interval.ms");
            require(peakActive.get() == writers.size(), "Expected all partition writers to overlap");
            require(blockedWriter == null || released, "Expected the injected database fault to recover");

            var checkpoints = new HashMap<TopicPartition, OffsetAndMetadata>();
            writers.forEach((partition, writer) -> checkpoints.put(partition, new OffsetAndMetadata(writer.completed.get())));
            consumer.commitSync(checkpoints, Duration.ofSeconds(5));
            System.out.printf("Queue peak=%d/%d per partition, writer overlap=%d, pauses=%d, resumes=%d, paused polls=%d, max poll gap=%d ms, elapsed=%d ms%n",
                    highWater, CAPACITY, peakActive.get(), pauses, resumes, pausedPolls, gap, elapsed);
        } finally {
            executor.shutdownNow();
            require(executor.awaitTermination(8, TimeUnit.SECONDS), "Database writers did not terminate");
        }
    }

    private static final class PartitionWriter {
        final String runId;
        final String fault;
        final java.util.concurrent.atomic.AtomicBoolean disconnected = new java.util.concurrent.atomic.AtomicBoolean();
        final java.util.concurrent.CompletableFuture<Void> reconnect = new java.util.concurrent.CompletableFuture<>();
        final AtomicInteger connectionFailures = new AtomicInteger();
        final AtomicInteger lockTimeouts = new AtomicInteger();
        final ArrayBlockingQueue<ConsumerRecord<String, String>> queue = new ArrayBlockingQueue<>(CAPACITY);
        final AtomicLong completed = new AtomicLong();
        boolean paused;
        int highWater;

        PartitionWriter(String runId, String fault) {
            this.runId = runId;
            this.fault = fault;
        }
    }

    private static void writeSlowly(PartitionWriter writer, AtomicInteger active, AtomicInteger peakActive) throws Exception {
        // Hold the pending record until the original session is gone and recovery is allowed.
        var first = writer.queue.take();
        if ("disconnect".equals(writer.fault)) {
            disconnectBeforeWrite();
            writer.disconnected.set(true);
            writer.reconnect.get(10, TimeUnit.SECONDS);
        }
        try (var db = writerConnection(writer);
             var delay = db.prepareStatement("SELECT SLEEP(0.20)");
             var insert = db.prepareStatement("INSERT INTO lab_backpressure_result (run_id, event_offset) VALUES (?, ?)")) {
            db.setAutoCommit(false);
            if ("lock".equals(writer.fault)) {
                try (var settings = db.createStatement()) {
                    settings.execute("SET SESSION innodb_lock_wait_timeout = 1");
                }
            }
            delay.setQueryTimeout(3);
            insert.setQueryTimeout(3);
            for (int index = 0; index < COUNT; index++) {
                var record = index == 0 ? first : writer.queue.take();
                require(record.offset() == index, "Expected one ordered DB writer");
                peakActive.accumulateAndGet(active.incrementAndGet(), Math::max);
                try {
                    try (var waited = delay.executeQuery()) {
                        require(waited.next() && waited.getInt(1) == 0, "MySQL delay did not finish");
                    }
                    insert.setString(1, writer.runId);
                    insert.setLong(2, record.offset());
                    insertWithRetry(db, insert, writer);
                    writer.completed.set(record.offset() + 1);
                } finally {
                    active.decrementAndGet();
                }
            }
        }
    }

    private static java.sql.Connection writerConnection(PartitionWriter writer) throws Exception {
        if (!"outage".equals(writer.fault)) {
            return connection();
        }
        long deadline = System.nanoTime() + Duration.ofSeconds(75).toNanos();
        while (true) {
            try {
                return connection();
            } catch (java.sql.SQLException failure) {
                if (failure.getSQLState() == null || !failure.getSQLState().startsWith("08")
                        || System.nanoTime() >= deadline) {
                    throw failure;
                }
                writer.connectionFailures.incrementAndGet();
                Thread.sleep(300);
            }
        }
    }

    private static void disconnectBeforeWrite() throws Exception {
        try (var original = connection(); var probe = original.createStatement()) {
            long id;
            try (var result = probe.executeQuery("SELECT CONNECTION_ID()")) {
                require(result.next(), "Missing writer connection ID");
                id = result.getLong(1);
            }
            try (var control = connection(); var kill = control.createStatement()) {
                kill.setQueryTimeout(3);
                kill.execute("KILL CONNECTION " + id);
            }
            try (var ignored = probe.executeQuery("SELECT 1")) {
                throw new IllegalStateException("Writer database connection should have been disconnected");
            } catch (java.sql.SQLException failure) {
                require(failure.getSQLState() != null && failure.getSQLState().startsWith("08"),
                        "Expected a connection failure, got SQLState " + failure.getSQLState());
                System.out.printf("MySQL writer session %d closed before INSERT; observed SQLState %s%n",
                        id, failure.getSQLState());
            }
        }
    }

    private static java.sql.Connection blockFirstWrite(PartitionWriter writer) throws java.sql.SQLException {
        var lock = connection();
        try {
            lock.setAutoCommit(false);
            try (var insert = lock.prepareStatement(
                    "INSERT INTO lab_backpressure_result (run_id, event_offset) VALUES (?, 0)")) {
                insert.setString(1, writer.runId);
                insert.executeUpdate();
            }
            return lock;
        } catch (java.sql.SQLException failure) {
            lock.close();
            throw failure;
        }
    }

    private static void insertWithRetry(java.sql.Connection db, java.sql.PreparedStatement insert,
                                        PartitionWriter writer) throws Exception {
        for (int attempt = 1; ; attempt++) {
            try {
                insert.executeUpdate();
            } catch (java.sql.SQLException failure) {
                db.rollback();
                if (!"lock".equals(writer.fault) || failure.getErrorCode() != 1205 || attempt >= 8) {
                    throw failure;
                }
                writer.lockTimeouts.incrementAndGet();
                Thread.sleep(200);
                continue;
            }
            db.commit();
            return;
        }
    }

    private static void verifyLedger(String id) throws Exception {
        try (var db = connection();
             var query = db.prepareStatement("SELECT COUNT(*) FROM lab_backpressure_result WHERE run_id = ?")) {
            query.setString(1, id);
            try (var rows = query.executeQuery()) {
                require(rows.next() && rows.getInt(1) == COUNT, "Unexpected durable row count");
            }
        }
    }

    static java.sql.Connection connection() throws java.sql.SQLException {
        String port = env("MYSQL_PORT", "13306");
        String url = env("LAB_JDBC_URL", "jdbc:mysql://127.0.0.1:" + port
                + "/shop?allowPublicKeyRetrieval=true&sslMode=DISABLED&connectTimeout=3000&socketTimeout=4000");
        return DriverManager.getConnection(url, "commerce", env("LAB_MYSQL_APP_PASSWORD", "commerce-lab"));
    }

    private static String env(String name, String fallback) {
        return System.getenv().getOrDefault(name, fallback);
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
