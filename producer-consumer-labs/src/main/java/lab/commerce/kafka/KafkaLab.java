package lab.commerce.kafka;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public final class KafkaLab {
    private static final String PARTITIONS = "lab.partitions";
    private static final String TRANSACTIONS = "lab.transactions";

    public static void main(String[] args) throws Exception {
        if (args.length == 2 && "offset-crash-worker".equals(args[0])) {
            DatabaseCommitCrashLab.offsetFirstCrashWorker(UUID.fromString(args[1]));
            return;
        }
        if (args.length == 2 && "db-crash-worker".equals(args[0])) {
            DatabaseCommitCrashLab.crashWorker(UUID.fromString(args[1]));
            return;
        }
        if (args.length == 3 && "schema-ddl".equals(args[0])) {
            SchemaDdlLab.run(Path.of(args[1]), args[2]);
            return;
        }
        if (args.length == 3 && "transaction-crash-worker".equals(args[0])) {
            crashWorker(UUID.fromString(args[1]).toString(), Long.parseLong(args[2]));
            return;
        }
        if (args.length == 3 && "invalid-bytes".equals(args[0])) {
            invalidBytes(UUID.fromString(args[1]), UUID.fromString(args[2]));
            return;
        }
        if (args.length == 6 && "offset-watch".equals(args[0])) {
            OffsetHealth.watch(args[1], args[2], Long.parseLong(args[3]),
                    Integer.parseInt(args[4]), Integer.parseInt(args[5]));
            return;
        }
        if (args.length == 4 && "offset-health".equals(args[0])) {
            OffsetHealth.run(args[1], args[2], Long.parseLong(args[3]));
            return;
        }
        if (args.length != 1) {
            throw new IllegalArgumentException("Usage: KafkaLab partitions|async-order|partition-routing|offset-lookup|topic-admin|consumer-commits|consumer-fetch|hot-key|db-batch|consumer-groups|consumer-recovery|producer-limits|producer-retry|transactions|transactional-pipeline|nonblocking-retry|db-commit-crash|offset-commit-crash|backpressure|backpressure-multi|backpressure-lock|backpressure-disconnect|backpressure-outage|dossier-p0|dossier-backfill|offset-health <topic> <group> <threshold>|offset-watch <topic> <group> <threshold> <interval-seconds> <samples>|invalid-bytes <id> <replayed-id>");
        }
        switch (args[0]) {
            case "moving-order-key" -> {
                UUID key;
                int hash;
                do {
                    key = UUID.randomUUID();
                    hash = org.apache.kafka.common.utils.Utils.toPositive(org.apache.kafka.common.utils.Utils.murmur2(
                            key.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8)));
                } while (hash % 8 == hash % 16);
                System.out.println(key);
            }
            case "partitions" -> partitions();
            case "async-order" -> asyncOrder();
            case "partition-routing" -> PartitionRoutingLab.run();
            case "offset-lookup" -> OffsetLookupLab.run();
            case "topic-admin" -> TopicAdminLab.run();
            case "consumer-groups" -> ConsumerGroupLab.run();
            case "consumer-commits" -> ConsumerCommitLab.run();
            case "consumer-fetch" -> ConsumerFetchLab.run();
            case "hot-key" -> HotKeyLab.run();
            case "db-batch" -> DatabaseBatchLab.run();
            case "consumer-recovery" -> ConsumerGroupLab.verifyRecoveryBoundaries();
            case "producer-limits" -> ProducerLimitsLab.run();
            case "producer-retry" -> ProducerRetryLab.run();
            case "transactions" -> transactions();
            case "transactional-pipeline" -> {
                transactionalPipeline();
                fencedProducer();
                transactionProcessCrash();
            }
            case "dossier-p0" -> DossierLab.run();
            case "dossier-backfill" -> DossierLab.runDurableBackfill();
            case "backpressure" -> BackpressureLab.run(1, "none");
            case "backpressure-multi" -> BackpressureLab.run(3, "none");
            case "backpressure-lock" -> BackpressureLab.run(3, "lock");
            case "backpressure-disconnect" -> BackpressureLab.run(3, "disconnect");
            case "backpressure-outage" -> BackpressureLab.run(3, "outage");
            case "nonblocking-retry" -> nonblockingRetry();
            case "db-commit-crash" -> DatabaseCommitCrashLab.run(false);
            case "offset-commit-crash" -> DatabaseCommitCrashLab.run(true);
            default -> throw new IllegalArgumentException("Unknown lab: " + args[0]);
        }
    }

    private static void invalidBytes(UUID id, UUID replayedId) throws Exception {
        try (var producer = new KafkaProducer<>(base(), new StringSerializer(), new ByteArraySerializer())) {
            for (var eventId : List.of(id, replayedId)) {
                // [CH07.02] C3 followed by 28 is not a valid UTF-8 sequence.
                var record = new ProducerRecord<>("lab.reliability.input", eventId.toString(),
                        new byte[]{(byte) 0xc3, 0x28});
                if (eventId.equals(replayedId)) {
                    record.headers().add("lab-replayed", new byte[]{1});
                }
                producer.send(record).get(15, TimeUnit.SECONDS);
            }
        }
    }

    private static void partitions() throws Exception {
        String key = UUID.randomUUID().toString();
        try (var producer = producer(false); var consumer = consumer("read_committed")) {
            var first = producer.send(new ProducerRecord<>(PARTITIONS, key, "first")).get(15, TimeUnit.SECONDS);
            var second = producer.send(new ProducerRecord<>(PARTITIONS, key, "second")).get(15, TimeUnit.SECONDS);
            require(first.partition() == second.partition() && first.offset() < second.offset(),
                    "Expected the same key to remain in one partition");
            var partition = new TopicPartition(PARTITIONS, first.partition());
            // [CH02.02] Assignment and seek allow replay independently of group offsets.
            consumer.assign(List.of(partition));
            for (int replay = 1; replay <= 2; replay++) {
                consumer.seek(partition, first.offset());
                var seen = read(consumer, partition, second.offset(), key);
                require(seen.equals(List.of("first", "second")), "Replay mismatch: " + seen);
                System.out.printf("Replay %d: partition=%d offsets=%d,%d values=%s%n",
                        replay, partition.partition(), first.offset(), second.offset(), seen);
            }
        }
    }

    private static void asyncOrder() throws Exception {
        String topic = "lab.async.order." + UUID.randomUUID();
        String key = "order-42";
        try (var admin = Admin.create(base()); var producer = producer(false);
             var consumer = consumer("read_committed")) {
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1))).all().get(15, TimeUnit.SECONDS);
            try {
                var created = producer.send(new ProducerRecord<>(topic, key, "CREATED")).get(15, TimeUnit.SECONDS);
                var paid = producer.send(new ProducerRecord<>(topic, key, "PAID")).get(15, TimeUnit.SECONDS);
                require(created.partition() == paid.partition() && created.offset() == 0 && paid.offset() == 1,
                        "Same key must be appended in order on the same partition");
                var partition = new TopicPartition(topic, created.partition());
                consumer.assign(List.of(partition));
                consumer.seek(partition, created.offset());
                var fetched = read(consumer, partition, paid.offset(), key);
                require(fetched.equals(List.of("CREATED", "PAID")), "Unexpected read order: " + fetched);

                // Force the first operation to wait for the second, without relying on sleep or scheduling.
                var allowCreated = new CompletableFuture<Void>();
                var completed = new java.util.concurrent.ConcurrentLinkedQueue<String>();
                try (var workers = Executors.newFixedThreadPool(2)) {
                    var first = workers.submit(() -> {
                        allowCreated.get(5, TimeUnit.SECONDS);
                        completed.add(fetched.getFirst());
                        return null;
                    });
                    var second = workers.submit(() -> {
                        completed.add(fetched.getLast());
                        allowCreated.complete(null);
                    });
                    second.get(5, TimeUnit.SECONDS);
                    first.get(5, TimeUnit.SECONDS);
                }
                require(List.copyOf(completed).equals(List.of("PAID", "CREATED")),
                        "Expected business completions to be reversed: " + completed);
                completed.clear();
                try (var worker = Executors.newSingleThreadExecutor()) {
                    var first = worker.submit(() -> completed.add(fetched.getFirst()));
                    var second = worker.submit(() -> completed.add(fetched.getLast()));
                    first.get(5, TimeUnit.SECONDS);
                    second.get(5, TimeUnit.SECONDS);
                }
                require(List.copyOf(completed).equals(fetched), "Serial processing must preserve fetched order");
                System.out.printf("Partition %d offsets 0,1: fetched %s; parallel [PAID, CREATED]; serial %s%n",
                        partition.partition(), fetched, completed);
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
            }
        }
    }

    private static void transactions() throws Exception {
        String key = UUID.randomUUID().toString();
        try (var producer = producer(true)) {
            // [CH09.02/03] The abort marker hides the first write from read_committed consumers.
            producer.initTransactions();
            producer.beginTransaction();
            var aborted = producer.send(new ProducerRecord<>(TRANSACTIONS, 0, key, "aborted")).get(15, TimeUnit.SECONDS);
            producer.abortTransaction();
            producer.beginTransaction();
            var committed = producer.send(new ProducerRecord<>(TRANSACTIONS, 0, key, "committed")).get(15, TimeUnit.SECONDS);
            producer.commitTransaction();
            var partition = new TopicPartition(TRANSACTIONS, 0);
            for (String isolation : List.of("read_uncommitted", "read_committed")) {
                try (var consumer = consumer(isolation)) {
                    consumer.assign(List.of(partition));
                    consumer.seek(partition, aborted.offset());
                    var seen = read(consumer, partition, committed.offset(), key);
                    var expected = isolation.equals("read_committed") ? List.of("committed") : List.of("aborted", "committed");
                    require(seen.equals(expected), isolation + " mismatch: " + seen);
                    System.out.printf("%s: %s%n", isolation, seen);
                }
            }
        }
    }

    private static void transactionalPipeline() throws Exception {
        String key = UUID.randomUUID().toString();
        String group = "lab-pipeline-" + key;
        var input = new TopicPartition(PARTITIONS, 0);
        var output = new TopicPartition(TRANSACTIONS, 0);
        try (var source = producer(false); var writer = producer(true);
             var visible = consumer("read_committed"); var unrestricted = consumer("read_uncommitted")) {
            writer.initTransactions();
            long start = source.send(new ProducerRecord<>(input.topic(), input.partition(), key, "order"))
                    .get(15, TimeUnit.SECONDS).offset();
            try (var worker = pipelineConsumer(group, input)) {
                worker.commitSync(Map.of(input, new OffsetAndMetadata(start)));
                require(read(worker, input, start, key).equals(List.of("order")), "Input must be consumed");
                writer.beginTransaction();
                long aborted = writer.send(new ProducerRecord<>(output.topic(), output.partition(), key, "aborted"))
                        .get(15, TimeUnit.SECONDS).offset();
                writer.sendOffsetsToTransaction(Map.of(input, new OffsetAndMetadata(start + 1)), worker.groupMetadata());
                long tail = source.send(new ProducerRecord<>(output.topic(), output.partition(), key, "tail"))
                        .get(15, TimeUnit.SECONDS).offset();

                // An open transaction holds back later records on the same output partition.
                long stable = visible.endOffsets(List.of(output), Duration.ofSeconds(10)).get(output);
                long high = unrestricted.endOffsets(List.of(output), Duration.ofSeconds(10)).get(output);
                require(stable <= aborted && high > tail, "Open transaction must separate the LSO from the readable end");
                System.out.printf("Open transaction: LSO=%d, read_uncommitted end=%d, tail=%d%n", stable, high, tail);
                writer.abortTransaction();
                visible.assign(List.of(output));
                visible.seek(output, aborted);
                require(read(visible, output, tail, key).equals(List.of("tail")),
                        "After abort, the later record must become visible without the aborted output");
            }
            try (var restarted = pipelineConsumer(group, input)) {
                require(restarted.position(input) == start, "Abort must leave the committed input offset unchanged");
                require(read(restarted, input, start, key).equals(List.of("order")), "Input must replay after abort");
                writer.beginTransaction();
                long committed = writer.send(new ProducerRecord<>(output.topic(), output.partition(), key, "ORDER"))
                        .get(15, TimeUnit.SECONDS).offset();
                writer.sendOffsetsToTransaction(Map.of(input, new OffsetAndMetadata(start + 1)), restarted.groupMetadata());
                writer.commitTransaction();
                visible.seek(output, committed);
                require(read(visible, output, committed, key).equals(List.of("ORDER")),
                        "Committed output must be visible");
            }
            try (var check = pipelineConsumer(group, input)) {
                require(check.position(input) == start + 1, "Committed output must advance the group offset");
            }
            System.out.println("Abort replayed the input; committing the transform published output and advanced its offset");
        }
    }

    private static void nonblockingRetry() throws Exception {
        String id = "lab-retry-" + UUID.randomUUID();
        String key = UUID.randomUUID().toString();
        var input = new TopicPartition(id + "-input", 0);
        var retry = new TopicPartition(id + "-retry", 0);
        var output = new TopicPartition(id + "-output", 0);
        try (var admin = org.apache.kafka.clients.admin.Admin.create(base()); var source = producer(false);
             var txn = producer(true); var visible = consumer("read_committed")) {
            var topics = List.of(input, retry, output).stream()
                    .map(tp -> new org.apache.kafka.clients.admin.NewTopic(tp.topic(), 1, (short) 1)
                            .configs(Map.of("retention.ms", "3600000"))).toList();
            admin.createTopics(topics).all().get(10, TimeUnit.SECONDS);
            append(source, input, key, "v1");
            append(source, input, key, "v2");
            txn.initTransactions();

            try (var primary = pipelineConsumer(id + "-primary", input)) {
                primary.commitSync(Map.of(input, new OffsetAndMetadata(0)));
                primary.seek(input, 0);
                require(read(primary, input, 0, key).equals(List.of("v1")), "Missing first input");
                // The first transfer is deliberately aborted. Neither its message nor its input offset survives.
                txn.beginTransaction();
                long discarded = append(txn, retry, key, "discarded");
                txn.sendOffsetsToTransaction(Map.of(input, new OffsetAndMetadata(1)), primary.groupMetadata());
                txn.abortTransaction();
                require(primary.committed(java.util.Set.of(input)).get(input).offset() == 0,
                        "Aborted handoff advanced the source group");

                primary.seek(input, 0);
                require(read(primary, input, 0, key).equals(List.of("v1")), "Original input did not replay");
                long delay = 3500 + java.util.concurrent.ThreadLocalRandom.current().nextLong(500);
                long due = System.currentTimeMillis() + delay;
                txn.beginTransaction();
                long queued = append(txn, retry, key, "v1:" + due + ":0");
                txn.sendOffsetsToTransaction(Map.of(input, new OffsetAndMetadata(1)), primary.groupMetadata());
                txn.commitTransaction();
                require(primary.committed(java.util.Set.of(input)).get(input).offset() == 1,
                        "Retry handoff did not atomically advance input offset");

                primary.seek(input, 1);
                require(read(primary, input, 1, key).equals(List.of("v2")), "Missing subsequent input");
                txn.beginTransaction();
                long second = append(txn, output, key, "v2");
                txn.sendOffsetsToTransaction(Map.of(input, new OffsetAndMetadata(2)), primary.groupMetadata());
                txn.commitTransaction();
                require(System.currentTimeMillis() < due, "Fixture did not process v2 before retry became due");

                try (var delayed = retryConsumer(id + "-delay", retry)) {
                    delayed.seek(retry, discarded);
                    var items = read(delayed, retry, queued, key);
                    require(items.equals(List.of("v1:" + due + ":0")), "Aborted retry record was visible");
                    var envelope = items.getFirst().split(":");
                    long readyAt = Long.parseLong(envelope[1]);
                    delayed.pause(List.of(retry));
                    // Keep polling during the delay; the source group already continued processing independently.
                    while (System.currentTimeMillis() < readyAt) {
                        delayed.poll(Duration.ofMillis(100));
                    }
                    delayed.resume(List.of(retry));
                    txn.beginTransaction();
                    long first = append(txn, output, key, envelope[0]);
                    txn.sendOffsetsToTransaction(Map.of(retry, new OffsetAndMetadata(queued + 1)), delayed.groupMetadata());
                    txn.commitTransaction();

                    visible.assign(List.of(output));
                    visible.seek(output, second);
                    require(read(visible, output, first, key).equals(List.of("v2", "v1")),
                            "Expected same-key output v2 before delayed v1");
                }
                System.out.printf("Retry committed with source offset; aborted handoff stayed invisible; v2 preceded v1 after %d ms delay%n", delay);
            }
        }
    }

    private static KafkaConsumer<String, String> retryConsumer(String group, TopicPartition input) {
        var config = base();
        config.put("group.id", group);
        config.put("enable.auto.commit", "false");
        config.put("isolation.level", "read_committed");
        var delayed = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
        delayed.assign(List.of(input));
        return delayed;
    }

    private static long append(KafkaProducer<String, String> writer, TopicPartition partition, String key, String value)
            throws Exception {
        return writer.send(new ProducerRecord<>(partition.topic(), partition.partition(), key, value))
                .get(10, TimeUnit.SECONDS).offset();
    }

    private static void fencedProducer() throws Exception {
        String id = "lab-fence-" + UUID.randomUUID();
        String key = UUID.randomUUID().toString();
        var partition = new TopicPartition(TRANSACTIONS, 0);
        try (var old = transactionalProducer(id); var replacement = transactionalProducer(id);
             var visible = consumer("read_committed")) {
            old.initTransactions();
            old.beginTransaction();
            long abandoned = old.send(new ProducerRecord<>(TRANSACTIONS, partition.partition(), key, "abandoned"))
                    .get(15, TimeUnit.SECONDS).offset();
            // A replacement using the same ID takes ownership and resolves the unfinished transaction.
            replacement.initTransactions();
            try {
                old.commitTransaction();
                throw new IllegalStateException("Expected the old producer to be fenced");
            } catch (org.apache.kafka.common.errors.ProducerFencedException |
                     org.apache.kafka.common.errors.InvalidProducerEpochException expected) {
                System.out.println("Replacement producer fenced the old epoch");
            }
            replacement.beginTransaction();
            long recovered = replacement.send(new ProducerRecord<>(TRANSACTIONS, partition.partition(), key, "recovered"))
                    .get(15, TimeUnit.SECONDS).offset();
            replacement.commitTransaction();
            visible.assign(List.of(partition));
            visible.seek(partition, abandoned);
            require(read(visible, partition, recovered, key).equals(List.of("recovered")),
                    "A replaced producer's abandoned output must stay hidden");
        }
    }

    private static void transactionProcessCrash() throws Exception {
        String key = UUID.randomUUID().toString();
        String group = "lab-crash-" + key;
        var input = new TopicPartition(PARTITIONS, 0);
        var output = new TopicPartition(TRANSACTIONS, 0);
        Path log = Files.createTempFile("kafka-crash-worker-", ".log");
        Process worker = null;
        try (var source = producer(false); var visible = consumer("read_committed")) {
            long start = source.send(new ProducerRecord<>(input.topic(), input.partition(), key, "crash-input"))
                    .get(15, TimeUnit.SECONDS).offset();
            try (var initial = pipelineConsumer(group, input)) {
                initial.commitSync(Map.of(input, new OffsetAndMetadata(start)));
            }
            String javaCommand = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            String classpath = String.join(File.pathSeparator, classLocation(KafkaLab.class),
                    classLocation(KafkaProducer.class), classLocation(Class.forName("org.slf4j.LoggerFactory")));
            worker = new ProcessBuilder(javaCommand, "-cp", classpath, KafkaLab.class.getName(),
                    "transaction-crash-worker", key, Long.toString(start))
                    .redirectErrorStream(true).redirectOutput(log.toFile()).start();
            long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
            Long abandoned = null;
            while (worker.isAlive() && System.nanoTime() < deadline && abandoned == null) {
                var ready = java.util.regex.Pattern.compile("(?m)^CRASH_READY:([0-9]+)\\s*$")
                        .matcher(Files.readString(log));
                if (ready.find()) {
                    abandoned = Long.parseLong(ready.group(1));
                } else {
                    Thread.sleep(50);
                }
            }
            require(abandoned != null, "Crash worker never staged its transaction: " + Files.readString(log));
            worker.destroyForcibly();
            require(worker.waitFor(5, TimeUnit.SECONDS), "Crash worker did not exit");

            long tail = source.send(new ProducerRecord<>(output.topic(), output.partition(), key, "after-crash"))
                    .get(15, TimeUnit.SECONDS).offset();
            long beforeTimeout = visible.endOffsets(List.of(output), Duration.ofSeconds(5)).get(output);
            require(beforeTimeout <= abandoned, "Expected open transaction to block the tail after the worker died");
            deadline = System.nanoTime() + Duration.ofSeconds(35).toNanos();
            long afterTimeout;
            do {
                afterTimeout = visible.endOffsets(List.of(output), Duration.ofSeconds(5)).get(output);
                if (afterTimeout > tail) {
                    break;
                }
                Thread.sleep(200);
            } while (System.nanoTime() < deadline);
            require(afterTimeout > tail, "Broker timeout did not release the tail");
            visible.assign(List.of(output));
            visible.seek(output, abandoned);
            require(read(visible, output, tail, key).equals(List.of("after-crash")),
                    "Timed-out output must stay invisible");
            try (var restarted = pipelineConsumer(group, input)) {
                require(restarted.position(input) == start, "Timeout must preserve the committed input offset");
                require(read(restarted, input, start, key).equals(List.of("crash-input")), "Input must replay after timeout");
            }
            System.out.printf("Forced process exit: LSO %d -> %d after broker timeout; input offset %d replayed%n",
                    beforeTimeout, afterTimeout, start);
        } finally {
            if (worker != null && worker.isAlive()) {
                worker.destroyForcibly();
                worker.waitFor(5, TimeUnit.SECONDS);
            }
            Files.deleteIfExists(log);
        }
    }

    private static String classLocation(Class<?> type) throws Exception {
        return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
    }

    private static void crashWorker(String key, long start) throws Exception {
        var input = new TopicPartition(PARTITIONS, 0);
        var config = base();
        config.put("transactional.id", "lab-crash-" + key);
        config.put("transaction.timeout.ms", "8000");
        config.put("max.block.ms", "15000");
        try (var writer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer());
             var worker = pipelineConsumer("lab-crash-" + key, input)) {
            writer.initTransactions();
            require(read(worker, input, start, key).equals(List.of("crash-input")), "Worker must consume its input");
            writer.beginTransaction();
            long offset = writer.send(new ProducerRecord<>(TRANSACTIONS, 0, key, "abandoned-worker"))
                    .get(15, TimeUnit.SECONDS).offset();
            writer.sendOffsetsToTransaction(Map.of(input, new OffsetAndMetadata(start + 1)), worker.groupMetadata());
            System.out.println("CRASH_READY:" + offset);
            Thread.sleep(30000);
        }
    }

    private static KafkaProducer<String, String> transactionalProducer(String id) {
        var config = base();
        config.put("max.block.ms", "15000");
        config.put("transactional.id", id);
        return new KafkaProducer<>(config, new StringSerializer(), new StringSerializer());
    }

    private static KafkaConsumer<String, String> pipelineConsumer(String group, TopicPartition input) {
        var config = base();
        config.put("group.id", group);
        config.put("auto.offset.reset", "none");
        config.put("enable.auto.commit", "false");
        config.put("default.api.timeout.ms", "15000");
        var worker = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
        worker.assign(List.of(input));
        return worker;
    }

    private static List<String> read(KafkaConsumer<String, String> consumer, TopicPartition partition, long lastOffset, String key) {
        var values = new java.util.ArrayList<String>();
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            for (var record : consumer.poll(Duration.ofMillis(250))) {
                if (record.offset() <= lastOffset && key.equals(record.key())) {
                    values.add(record.value());
                }
            }
            if (consumer.position(partition, Duration.ofSeconds(2)) > lastOffset) {
                return values;
            }
        }
        throw new IllegalStateException("Timed out before reading offset " + lastOffset);
    }

    private static KafkaProducer<String, String> producer(boolean transactional) {
        if (transactional) {
            return transactionalProducer("lab-" + UUID.randomUUID());
        }
        var config = base();
        config.put("max.block.ms", "15000");
        return new KafkaProducer<>(config, new StringSerializer(), new StringSerializer());
    }

    private static KafkaConsumer<String, String> consumer(String isolation) {
        var config = base();
        config.put("default.api.timeout.ms", "15000");
        config.put("enable.auto.commit", "false");
        config.put("isolation.level", isolation);
        return new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
    }

    private static Properties base() {
        var config = new Properties();
        config.put("bootstrap.servers", System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092"));
        return config;
    }

    private static void require(boolean condition, String failure) {
        if (!condition) {
            throw new IllegalStateException(failure);
        }
    }
}
