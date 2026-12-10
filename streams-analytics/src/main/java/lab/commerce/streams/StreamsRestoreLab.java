package lab.commerce.streams;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.state.Stores;

public final class StreamsRestoreLab {
    private static final int PARTITIONS = 3;
    private static final String BROKERS = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");

    public static void main(String[] args) throws Exception {
        if (args.length == 3 && "worker".equals(args[0])) {
            runWorker(UUID.fromString(args[1]), args[2]);
            return;
        }

        String mode = args.length == 0 ? "cold" : args[0];
        require(args.length <= 1 && List.of("cold", "standby", "restart", "scale").contains(mode),
                "Expected cold, standby, restart, or scale mode");
        boolean standby = "standby".equals(mode);
        UUID runId = UUID.randomUUID();
        String app = "lab-streams-restore-" + runId;
        String input = app + "-input";
        String output = app + "-output";
        String repartition = app + "-by-customer-repartition";
        String changelog = app + "-customer-counts-changelog";
        var states = Map.<String, Object>of("bootstrap.servers", BROKERS, "request.timeout.ms", 5000,
                "default.api.timeout.ms", 10000);
        try (var admin = Admin.create(states);
             var producer = new KafkaProducer<>(states, new StringSerializer(), new StringSerializer())) {
            admin.createTopics(List.of(new NewTopic(input, PARTITIONS, (short) 1),
                    new NewTopic(output, PARTITIONS, (short) 1))).all().get(10, TimeUnit.SECONDS);
            Process a = null;
            Process b = null;
            try {
                a = startWorker(runId, mode);
                long aPid = a.pid();
                waitForMember(admin, app, member -> owns(member, aPid, repartition));

                var customers = customersByPartition();
                for (String customer : customers.values()) {
                    publish(producer, input, customer);
                    publish(producer, input, customer);
                }
                var totals = new HashMap<String, Long>();
                try (var reader = outputReader(output)) {
                    waitForTotals(reader, totals, counts -> customers.values().stream()
                            .allMatch(customer -> counts.getOrDefault(customer, 0L) == 2L));
                    if ("scale".equals(mode)) {
                        var oneThread = awaitThreadAssignments(admin, app, aPid, repartition, 1);
                        a.getOutputStream().write('+');
                        a.getOutputStream().flush();
                        var threeThreads = awaitThreadAssignments(admin, app, aPid, repartition, 3);
                        for (String customer : customers.values()) {
                            publish(producer, input, customer);
                        }
                        waitForTotals(reader, totals, counts -> customers.values().stream()
                                .allMatch(customer -> counts.getOrDefault(customer, 0L) == 3L));

                        a.getOutputStream().write('-');
                        a.getOutputStream().flush();
                        var reducedThreads = awaitThreadAssignments(admin, app, aPid, repartition, 1);
                        for (String customer : customers.values()) {
                            publish(producer, input, customer);
                        }
                        waitForTotals(reader, totals, counts -> customers.values().stream()
                                .allMatch(customer -> counts.getOrDefault(customer, 0L) == 4L));
                        System.out.printf("Same worker %d scaled 1 -> 3 -> 1: %s -> %s -> %s; all counts 2 -> 3 -> 4%n",
                                aPid, oneThread, threeThreads, reducedThreads);
                        return;
                    }
                    if ("restart".equals(mode)) {
                        a.getOutputStream().close();
                        require(a.waitFor(25, TimeUnit.SECONDS) && a.exitValue() == 0, "Worker did not close cleanly");
                        var local = restartStateDir(runId);
                        for (int partition : customers.keySet()) {
                            require(java.nio.file.Files.isRegularFile(storePath(local, runId, partition).resolve("CURRENT")),
                                    "Missing the saved RocksDB for partition " + partition);
                        }
                        b = startWorker(runId, mode);
                        long restartedPid = b.pid();
                        waitForMember(admin, app, member -> member.clientId().startsWith("worker-" + restartedPid + "-")
                                && member.assignment().topicPartitions().stream()
                                .filter(partition -> partition.topic().equals(repartition)).count() == PARTITIONS);
                        for (String customer : customers.values()) {
                            publish(producer, input, customer);
                        }
                        waitForTotals(reader, totals, counts -> customers.values().stream()
                                .allMatch(customer -> counts.getOrDefault(customer, 0L) == 3L));
                        for (int partition : customers.keySet()) {
                            require(!java.nio.file.Files.exists(local.resolve("replayed-" + partition)),
                                    "Restart replayed saved RocksDB partition " + partition);
                        }
                        System.out.printf("Worker %d reused worker %d RocksDB directory; all counts advanced 2 -> 3 without replay%n",
                                restartedPid, aPid);
                        return;
                    }
                    b = startWorker(runId, mode);
                    long bPid = b.pid();
                    waitForMember(admin, app, member -> owns(member, bPid, repartition));
                    var aAssignment = waitForMember(admin, app, member -> owns(member, aPid, repartition));
                    int movedPartition = aAssignment.assignment().topicPartitions().stream()
                            .filter(partition -> partition.topic().equals(repartition)).findFirst().orElseThrow().partition();
                    String movedCustomer = customers.get(movedPartition);

                    var internals = admin.describeTopics(List.of(repartition, changelog)).allTopicNames()
                            .get(10, TimeUnit.SECONDS);
                    require(internals.values().stream().allMatch(topic -> topic.partitions().size() == PARTITIONS),
                            "Both internal topics must have three partitions");
                    System.out.printf("Repartition and changelog present; A owns partition %d with customer %s at count 2%n",
                            movedPartition, movedCustomer);

                    if (standby) {
                        awaitStandby(runId, b, movedPartition);
                    }
                    a.destroyForcibly();
                    require(a.waitFor(5, TimeUnit.SECONDS), "Worker A did not exit");
                    var moved = new TopicPartition(repartition, movedPartition);
                    waitForMember(admin, app, member -> member.clientId().startsWith("worker-" + bPid + "-")
                            && member.assignment().topicPartitions().contains(moved));
                    publish(producer, input, movedCustomer);
                    waitForTotals(reader, totals, counts -> counts.getOrDefault(movedCustomer, 0L) == 3L);
                    if (standby) {
                        require(!java.nio.file.Files.exists(stateDir(runId, bPid).resolve("replayed-" + movedPartition)),
                                "Promoted standby replayed changelog records during active restore");
                        System.out.printf("B promoted RocksDB standby partition %d without replay and published count 3%n",
                                movedPartition);
                    } else {
                        System.out.printf("B took partition %d and restored count 2 before publishing count 3%n", movedPartition);
                    }
                }
            } finally {
                stopWorker(a);
                stopWorker(b);
            }
        }
    }

    private static Map<Integer, String> customersByPartition() {
        var customers = new HashMap<Integer, String>();
        for (int index = 0; customers.size() < PARTITIONS; index++) {
            String customer = "customer-" + index;
            int partition = Utils.toPositive(Utils.murmur2(customer.getBytes(StandardCharsets.UTF_8))) % PARTITIONS;
            customers.putIfAbsent(partition, customer);
        }
        return customers;
    }

    private static void publish(KafkaProducer<String, String> producer, String input, String customer) throws Exception {
        producer.send(new ProducerRecord<>(input, UUID.randomUUID().toString(), customer)).get(10, TimeUnit.SECONDS);
    }

    private static KafkaConsumer<String, Long> outputReader(String topic) {
        var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", BROKERS, "isolation.level", "read_committed",
                "enable.auto.commit", false, "auto.offset.reset", "earliest"),
                new StringDeserializer(), new LongDeserializer());
        reader.assign(java.util.stream.IntStream.range(0, PARTITIONS)
                .mapToObj(partition -> new TopicPartition(topic, partition)).toList());
        return reader;
    }

    private static void waitForTotals(KafkaConsumer<String, Long> reader, Map<String, Long> totals,
                                      Predicate<Map<String, Long>> expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(40).toNanos();
        do {
            for (var record : reader.poll(Duration.ofMillis(250))) {
                totals.put(record.key(), record.value());
            }
            if (expected.test(totals)) {
                return;
            }
        } while (System.nanoTime() < deadline);
        throw new IllegalStateException("Unexpected committed output: " + totals);
    }

    private static boolean owns(MemberDescription member, long pid, String topic) {
        return member.clientId().startsWith("worker-" + pid + "-")
                && member.assignment().topicPartitions().stream().anyMatch(partition -> partition.topic().equals(topic));
    }

    private static MemberDescription waitForMember(Admin admin, String app, Predicate<MemberDescription> predicate)
            throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        do {
            try {
                var description = admin.describeConsumerGroups(List.of(app)).all().get(10, TimeUnit.SECONDS).get(app);
                if (description.groupState() == org.apache.kafka.common.GroupState.STABLE) {
                    var member = description.members().stream().filter(predicate).findFirst();
                    if (member.isPresent()) {
                        return member.get();
                    }
                }
            } catch (java.util.concurrent.ExecutionException failure) {
                if (!(failure.getCause() instanceof org.apache.kafka.common.errors.GroupIdNotFoundException)) {
                    throw failure;
                }
            }
            Thread.sleep(300);
        } while (System.nanoTime() < deadline);
        throw new IllegalStateException("Expected active task assignment in " + app);
    }

    private static Map<String, List<Integer>> awaitThreadAssignments(Admin admin, String app, long pid,
                                                                    String repartition, int threads) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        do {
            var group = admin.describeConsumerGroups(List.of(app)).all().get(10, TimeUnit.SECONDS).get(app);
            if (group.groupState() == org.apache.kafka.common.GroupState.STABLE && group.members().size() == threads) {
                var assignments = new java.util.TreeMap<String, List<Integer>>();
                for (var member : group.members()) {
                    if (member.clientId().startsWith("worker-" + pid + "-")) {
                        var partitions = member.assignment().topicPartitions().stream()
                                .filter(partition -> partition.topic().equals(repartition))
                                .map(TopicPartition::partition).sorted().toList();
                        assignments.put(member.clientId(), partitions);
                    }
                }
                var partitions = assignments.values().stream().flatMap(List::stream).sorted().toList();
                if (assignments.size() == threads && partitions.equals(List.of(0, 1, 2))
                        && assignments.values().stream().allMatch(owned -> owned.size() == PARTITIONS / threads)) {
                    return assignments;
                }
            }
            Thread.sleep(250);
        } while (System.nanoTime() < deadline);
        throw new IllegalStateException("Expected " + threads + " threads to own the repartition tasks");
    }

    private static Process startWorker(UUID runId, String mode) throws Exception {
        String javaCommand = java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java").toString();
        return new ProcessBuilder(javaCommand, "-cp", workerClasspath(),
                StreamsRestoreLab.class.getName(), "worker", runId.toString(), mode).redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
    }

    private static String workerClasspath() throws Exception {
        if (StreamsRestoreLab.class.getClassLoader() instanceof java.net.URLClassLoader loader) {
            var paths = new java.util.ArrayList<String>();
            for (var url : loader.getURLs()) {
                paths.add(java.nio.file.Path.of(url.toURI()).toString());
            }
            return String.join(java.io.File.pathSeparator, paths);
        }
        return System.getProperty("java.class.path");
    }

    private static void stopWorker(Process worker) throws InterruptedException {
        if (worker != null && worker.isAlive()) {
            worker.destroyForcibly();
            worker.waitFor(5, TimeUnit.SECONDS);
        }
    }

    private static void runWorker(UUID runId, String mode) throws Exception {
        boolean standby = "standby".equals(mode);
        boolean restart = "restart".equals(mode);
        boolean scale = "scale".equals(mode);
        boolean persistent = standby || restart || scale;
        String app = "lab-streams-restore-" + runId;
        var builder = new StreamsBuilder();
        builder.stream(app + "-input", Consumed.with(Serdes.String(), Serdes.String()))
                .selectKey((orderId, customer) -> customer)
                .repartition(Repartitioned.<String, String>as("by-customer")
                        .withKeySerde(Serdes.String()).withValueSerde(Serdes.String()).withNumberOfPartitions(PARTITIONS))
                .groupByKey()
                .count(Materialized.<String, Long>as(persistent ? Stores.persistentKeyValueStore("customer-counts") : Stores.inMemoryKeyValueStore("customer-counts"))
                        .withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()))
                .toStream()
                .to(app + "-output", Produced.with(Serdes.String(), Serdes.Long()));

        var config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, app);
        long pid = ProcessHandle.current().pid();
        config.put(StreamsConfig.CLIENT_ID_CONFIG, "worker-" + pid);
        var statePath = restart ? restartStateDir(runId) : stateDir(runId, pid);
        config.put(StreamsConfig.STATE_DIR_CONFIG, statePath.toString());
        config.put(StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, standby ? 1 : 0);
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BROKERS);
        config.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        config.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        config.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        config.put(StreamsConfig.consumerPrefix("session.timeout.ms"), 10000);
        config.put(StreamsConfig.consumerPrefix("heartbeat.interval.ms"), 3000);
        config.put(StreamsConfig.consumerPrefix("max.poll.interval.ms"), 15000);
        config.put(StreamsConfig.consumerPrefix("auto.offset.reset"), "earliest");
        config.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 200);
        var closed = new java.util.concurrent.CountDownLatch(1);
        try (var streams = new KafkaStreams(builder.build(), config)) {
            if (standby) {
                streams.setStandbyUpdateListener(new org.apache.kafka.streams.processor.StandbyUpdateListener() {
                    @Override
                    public void onUpdateStart(TopicPartition partition, String store, long offset) {}

                    @Override
                    public void onBatchLoaded(TopicPartition partition, String store,
                                              org.apache.kafka.streams.processor.TaskId task,
                                              long batchEnd, long batchSize, long end) {
                        if (batchSize > 0 && batchEnd >= end - 1) {
                            writeMarker(statePath, "standby-" + partition.partition(), batchEnd);
                        }
                    }

                    @Override
                    public void onUpdateSuspended(TopicPartition partition, String store, long offset, long end,
                                                  SuspendReason reason) {}
                });
            }
            streams.setGlobalStateRestoreListener(new org.apache.kafka.streams.processor.StateRestoreListener() {
                @Override
                public void onRestoreStart(TopicPartition partition, String store, long first, long last) {}

                @Override
                public void onBatchRestored(TopicPartition partition, String store, long offset, long records) {}

                @Override
                public void onRestoreEnd(TopicPartition partition, String store, long records) {
                    if (records > 0) {
                        if (persistent) { writeMarker(statePath, "replayed-" + partition.partition(), records); }
                        System.out.printf("Worker %d restored %d changelog records for %s partition %d%n",
                                pid, records, store, partition.partition());
                    }
                }
            });
            streams.setStateListener((state, previous) -> {
                if (state == KafkaStreams.State.ERROR) {
                    closed.countDown();
                }
            });
            streams.start();
            if (restart || scale) {
                Thread.ofVirtual().start(() -> {
                    try {
                        if (scale) {
                            require(System.in.read() == '+', "Expected scale-up command");
                            streams.addStreamThread().orElseThrow();
                            streams.addStreamThread().orElseThrow();
                            require(System.in.read() == '-', "Expected scale-down command");
                            streams.removeStreamThread(Duration.ofSeconds(20)).orElseThrow();
                            streams.removeStreamThread(Duration.ofSeconds(20)).orElseThrow();
                        }
                        System.in.read();
                    } catch (java.io.IOException error) {
                        throw new java.io.UncheckedIOException(error);
                    } finally {
                        closed.countDown();
                    }
                });
            }
            closed.await();
            if ((restart || scale) && streams.state() != KafkaStreams.State.ERROR) {
                require(streams.close(Duration.ofSeconds(15)), "Streams did not close within the grace period");
                return;
            }
            throw new IllegalStateException("Worker entered ERROR state");
        }
    }

    private static java.nio.file.Path restartStateDir(UUID runId) {
        return java.nio.file.Path.of(System.getProperty("java.io.tmpdir"), "lab-streams-restore-" + runId + "-restart");
    }

    private static java.nio.file.Path storePath(java.nio.file.Path root, UUID runId, int partition) {
        return root.resolve("lab-streams-restore-" + runId)
                .resolve("1_" + partition).resolve("rocksdb").resolve("customer-counts");
    }

    private static java.nio.file.Path stateDir(UUID runId, long pid) {
        return java.nio.file.Path.of(System.getProperty("java.io.tmpdir"), "lab-streams-restore-" + runId + "-" + pid);
    }

    private static void awaitStandby(UUID runId, Process worker, int partition) throws Exception {
        var path = stateDir(runId, worker.pid());
        var marker = path.resolve("standby-" + partition);
        long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        while (worker.isAlive() && !java.nio.file.Files.isRegularFile(marker) && System.nanoTime() < deadline) {
            Thread.sleep(250);
        }
        require(java.nio.file.Files.isRegularFile(marker), "Standby did not catch up for partition " + partition);
        var database = storePath(path, runId, partition);
        require(java.nio.file.Files.isRegularFile(database.resolve("CURRENT")),
                "Standby RocksDB files were not found for partition " + partition);
        System.out.printf("B loaded standby changelog for partition %d at offset %s before A stopped%n",
                partition, java.nio.file.Files.readString(marker));
    }

    private static void writeMarker(java.nio.file.Path path, String name, long value) {
        try {
            java.nio.file.Files.writeString(path.resolve(name), Long.toString(value));
        } catch (java.io.IOException error) {
            throw new java.io.UncheckedIOException(error);
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
