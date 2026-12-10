package lab.commerce.kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.function.BooleanSupplier;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.apache.kafka.clients.consumer.RoundRobinAssignor;
import org.apache.kafka.clients.consumer.StickyAssignor;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

final class ConsumerGroupLab {
    private static final int PARTITIONS = 3;
    private static final String BROKERS = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");
    private static final Duration POLL = Duration.ofMillis(100);

    static void run() throws Exception {
        verify(RangeAssignor.class, false);
        verify(CooperativeStickyAssignor.class, true);
        verify(RoundRobinAssignor.class, false);
        verify(StickyAssignor.class, false);
        verifyAssignmentTradeoffs();
        verifyProtocols();
    }

    static void verifyRecoveryBoundaries() throws Exception {
        String topic = "lab.group.recovery." + UUID.randomUUID();
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKERS, "request.timeout.ms", 5000, "default.api.timeout.ms", 10000));
             var producer = new KafkaProducer<>(Map.of("bootstrap.servers", BROKERS, "max.block.ms", 10000),
                     new StringSerializer(), new StringSerializer())) {
            admin.createTopics(List.of(new NewTopic(topic, PARTITIONS, (short) 1)
                    .configs(Map.of("retention.ms", "3600000")))).all().get(10, TimeUnit.SECONDS);
            try {
                publish(producer, topic, "handled");
                publish(producer, topic, "pending");
                verifyRevokeCheckpoint(admin, topic);
                verifyStaticSessionExpiry(admin, topic);
                verifyWakeup(topic);
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static void verifyRevokeCheckpoint(Admin admin, String topic) throws Exception {
        String group = topic + ".revoke";
        try (var a = new Member(topic, group, RangeAssignor.class);
             var b = new Member(topic, group, RangeAssignor.class)) {
            var processed = new java.util.HashMap<TopicPartition, OffsetAndMetadata>();
            var checkpoints = new java.util.HashMap<TopicPartition, OffsetAndMetadata>();
            a.consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> revoked) {
                    var offsets = new java.util.HashMap<TopicPartition, OffsetAndMetadata>();
                    for (var partition : revoked) {
                        if (processed.containsKey(partition)) {
                            offsets.put(partition, processed.get(partition));
                        }
                    }
                    if (!offsets.isEmpty()) {
                        a.consumer.commitSync(offsets, Duration.ofSeconds(5));
                        checkpoints.putAll(offsets);
                    }
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {}

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions) {
                    partitions.forEach(processed::remove);
                }
            });
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            var pendingPartitions = new HashSet<TopicPartition>();
            while (pendingPartitions.size() < PARTITIONS && System.nanoTime() < deadline) {
                for (var record : a.consumer.poll(POLL)) {
                    var partition = new TopicPartition(record.topic(), record.partition());
                    if (record.offset() == 0 && record.value().equals("handled")) {
                        processed.put(partition, new OffsetAndMetadata(record.offset() + 1));
                    }
                    if (record.offset() == 1 && record.value().equals("pending")) {
                        pendingPartitions.add(partition);
                    }
                }
            }
            require(processed.size() == PARTITIONS && pendingPartitions.size() == PARTITIONS,
                    "Need completed and already fetched pending records in all partitions");
            require(admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS).isEmpty(),
                    "Offset must be uncommitted before revocation");

            b.subscribe();
            await(() -> distributed(a, b) && !b.seen.isEmpty(), a, b);
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
            require(checkpoints.size() == PARTITIONS && committed.size() == PARTITIONS
                            && committed.values().stream().allMatch(offset -> offset.offset() == 1)
                            && b.seen.size() == b.consumer.assignment().size()
                            && b.seen.stream().allMatch("1:pending"::equals),
                    "Revocation checkpoint must persist offset 1 and the new owner must reprocess only pending records");
            System.out.printf("Revocation checkpoint: offsets 1 persisted for all partitions; new owner read %s%n", b.seen);
        }
    }

    private static void verifyStaticSessionExpiry(Admin admin, String topic) throws Exception {
        String group = topic + ".expired";
        var stable = Map.of("group.instance.id", "expiring", "heartbeat.interval.ms", "500",
                "session.timeout.ms", "6000", "max.poll.interval.ms", "1500");
        try (var a = new Member(topic, group, stable);
             var b = new Member(topic, group, Map.of("group.instance.id", "survivor",
                     "session.timeout.ms", "6000", "heartbeat.interval.ms", "500"))) {
            a.subscribe();
            b.subscribe();
            await(() -> distributed(a, b), a, b);
            int generation = b.consumer.groupMetadata().generationId();
            long pausedAt = System.nanoTime();
            // The static member exceeds max.poll.interval.ms without explicitly leaving.
            // Keep the surviving member polling on the owning thread.
            while (System.nanoTime() - pausedAt < Duration.ofMillis(2500).toNanos()) {
                b.consumer.poll(POLL);
            }
            require(b.consumer.groupMetadata().generationId() == generation
                            && b.consumer.assignment().size() < PARTITIONS,
                    "Static assignment moved before session expiry");
            await(() -> b.consumer.assignment().size() == PARTITIONS
                    && b.consumer.groupMetadata().generationId() > generation, b);
            var groupState = admin.describeConsumerGroups(List.of(group)).describedGroups().get(group)
                    .get(10, TimeUnit.SECONDS);
            require(groupState.members().size() == 1
                            && groupState.members().iterator().next().groupInstanceId().orElseThrow().equals("survivor"),
                    "Expired static member remained in broker group metadata");
            var expiredAssignment = Set.copyOf(a.consumer.assignment());
            require(!expiredAssignment.isEmpty(), "Missing original assignment for expired member");
            await(() -> !a.lost.isEmpty(), a, b);
            require(a.lost.equals(expiredAssignment), "Lost callback omitted partitions: " + a.lost);
            require(admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS).isEmpty(), "Lost member must not commit");
            System.out.println("Expired member received onPartitionsLost for " + a.lost);
            System.out.printf("Static session expired: survivor took all partitions after %d ms, generation %d -> %d%n",
                    Duration.ofNanos(System.nanoTime() - pausedAt).toMillis(), generation,
                    b.consumer.groupMetadata().generationId());
        }
    }

    private static void verifyWakeup(String topic) throws Exception {
        var ready = new CompletableFuture<KafkaConsumer<String, String>>();
        try (var executor = Executors.newSingleThreadExecutor()) {
            var done = executor.submit(() -> {
                try (var member = new Member(topic, topic + ".wakeup", RangeAssignor.class)) {
                    member.subscribe();
                    await(() -> member.consumer.assignment().size() == PARTITIONS, member);
                    ready.complete(member.consumer);
                    try {
                        while (!Thread.currentThread().isInterrupted()) {
                            member.consumer.poll(Duration.ofSeconds(30));
                        }
                    } catch (WakeupException expected) {
                        return;
                    }
                    throw new IllegalStateException("Poll worker stopped without wakeup");
                }
            });
            try {
                // Wakeup is the only consumer operation called from the controlling thread.
                ready.get(30, TimeUnit.SECONDS).wakeup();
                done.get(10, TimeUnit.SECONDS);
            } finally {
                done.cancel(true);
            }
        }
        System.out.println("WakeupException interrupted poll; consumer closed on its owning thread");
    }

    private static void verifyAssignmentTradeoffs() throws Exception {
        String prefix = "lab.group.assignors." + UUID.randomUUID();
        List<String> topics = List.of(prefix + ".a", prefix + ".b");
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKERS))) {
            admin.createTopics(topics.stream().map(topic -> new NewTopic(topic, PARTITIONS, (short) 1)
                    .configs(Map.of("retention.ms", "3600000"))).toList()).all().get(10, TimeUnit.SECONDS);
        }
        for (var assignor : List.of(RangeAssignor.class, RoundRobinAssignor.class, StickyAssignor.class)) {
            String group = prefix + "." + assignor.getSimpleName();
            try (var a = new Member(topics.getFirst(), group, assignor);
                 var b = new Member(topics.getFirst(), group, assignor)) {
                a.consumer.subscribe(topics, a);
                await(() -> a.consumer.assignment().size() == 6, a);
                b.consumer.subscribe(topics, b);
                await(() -> ownsAll(6, a, b), a, b);
                var spread = List.of(a.consumer.assignment().size(), b.consumer.assignment().size())
                        .stream().sorted().toList();
                var expected = assignor == RangeAssignor.class ? List.of(2, 4) : List.of(3, 3);
                require(spread.equals(expected), "Unexpected distribution for " + assignor.getSimpleName() + ": " + spread);
                System.out.printf("%s across two 3-partition topics: %s%n", assignor.getSimpleName(), spread);
                if (assignor == StickyAssignor.class) {
                    var originalA = new HashSet<>(a.consumer.assignment());
                    var originalB = new HashSet<>(b.consumer.assignment());
                    try (var c = new Member(topics.getFirst(), group, assignor)) {
                        c.consumer.subscribe(topics, c);
                        await(() -> ownsAll(6, a, b, c), a, b, c);
                        require(List.of(a, b, c).stream().allMatch(member -> member.consumer.assignment().size() == 2)
                                && originalA.containsAll(a.consumer.assignment())
                                && originalB.containsAll(b.consumer.assignment()),
                                "Sticky must rebalance to 2/2/2 without moving extra partitions between incumbents");
                        System.out.println("Sticky: third member joined; exactly two of six partitions changed owner");
                    }
                }
            }
        }
    }

    private static boolean ownsAll(int count, Member... members) {
        var assignments = java.util.Arrays.stream(members).map(member -> member.consumer.assignment()).toList();
        return assignments.stream().noneMatch(Collection::isEmpty)
                && assignments.stream().mapToInt(Collection::size).sum() == count
                && assignments.stream().flatMap(Collection::stream).distinct().count() == count;
    }

    private static void verifyProtocols() throws Exception {
        String topic = "lab.group.protocol." + UUID.randomUUID();
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKERS, "request.timeout.ms", 5000,
                "default.api.timeout.ms", 10000))) {
            admin.createTopics(List.of(new NewTopic(topic, PARTITIONS, (short) 1)
                    .configs(Map.of("retention.ms", "3600000")))).all().get(10, TimeUnit.SECONDS);
        }
        var serverAssignment = Map.of("group.protocol", "consumer", "group.remote.assignor", "uniform");
        try (var a = new Member(topic, topic + ".consumer", serverAssignment);
             var b = new Member(topic, topic + ".consumer", serverAssignment)) {
            a.subscribe();
            b.subscribe();
            await(() -> distributed(a, b), a, b);
            System.out.println("Consumer protocol: server-side uniform assigned three partitions to two members");
        }

        String group = topic + ".static";
        try (var leader = new Member(topic, group, Map.of("group.instance.id", "stable-a"))) {
            leader.subscribe();
            await(() -> leader.consumer.assignment().size() == PARTITIONS, leader);
            var identity = Map.of("group.instance.id", "stable-b");
            java.util.Set<TopicPartition> original;
            int generation;
            try (var follower = new Member(topic, group, identity)) {
                follower.subscribe();
                await(() -> distributed(leader, follower), leader, follower);
                original = java.util.Set.copyOf(follower.consumer.assignment());
                generation = leader.consumer.groupMetadata().generationId();
            }
            leader.revoked.clear();
            try (var replacement = new Member(topic, group, identity)) {
                replacement.subscribe();
                await(() -> distributed(leader, replacement), leader, replacement);
                require(original.equals(replacement.consumer.assignment())
                                && leader.consumer.groupMetadata().generationId() == generation
                                && leader.revoked.isEmpty(),
                        "Static non-leader reconnect should preserve assignment and generation");
            }
            System.out.printf("Classic static member stable-b rejoined generation %d with %d partition(s); leader revoked none%n",
                    generation, original.size());
        }
    }

    private static void verify(Class<?> strategy, boolean cooperative) throws Exception {
        String topic = "lab.group." + UUID.randomUUID();
        String group = topic + ".worker";
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKERS, "request.timeout.ms", 5000,
                     "default.api.timeout.ms", 10000));
             var producer = new KafkaProducer<>(Map.of("bootstrap.servers", BROKERS, "max.block.ms", 10000),
                     new StringSerializer(), new StringSerializer())) {
            admin.createTopics(List.of(new NewTopic(topic, PARTITIONS, (short) 1)
                    .configs(Map.of("retention.ms", "3600000")))).all().get(10, TimeUnit.SECONDS);
            publish(producer, topic, "first");
            var first = new Member(topic, group, strategy);
            first.subscribe();
            boolean firstClosed = false;
            try (var second = new Member(topic, group, strategy)) {
                await(() -> first.seen.size() == PARTITIONS, first);
                require(first.consumer.assignment().size() == PARTITIONS, "First member must own the whole topic");
                var offsets = new java.util.HashMap<TopicPartition, OffsetAndMetadata>();
                for (var partition : first.consumer.assignment()) {
                    offsets.put(partition, new OffsetAndMetadata(1));
                }
                first.consumer.commitSync(offsets, Duration.ofSeconds(5));

                second.subscribe();
                await(() -> distributed(first, second), first, second);
                int revoked = first.revoked.stream().mapToInt(List::size).max().orElse(0);
                require(cooperative ? revoked > 0 && revoked < PARTITIONS : revoked == PARTITIONS,
                        "Unexpected revocation scope: " + first.revoked);
                System.out.printf("%s: A=%s B=%s max revoked=%d%n", strategy.getSimpleName(),
                        first.consumer.assignment(), second.consumer.assignment(), revoked);

                // Close on the owning thread; B continues polling until it has all partitions.
                first.close();
                firstClosed = true;
                await(() -> second.consumer.assignment().size() == PARTITIONS, second);
                publish(producer, topic, "second");
                await(() -> second.seen.size() >= PARTITIONS, second);
                require(second.consumer.assignment().size() == PARTITIONS
                        && second.seen.size() == PARTITIONS
                        && second.seen.stream().allMatch(value -> value.equals("1:second")),
                        "New owner must resume at committed offsets: " + second.seen);
            } finally {
                if (!firstClosed) {
                    first.close();
                }
            }
            try (var independent = new Member(topic, group + ".independent", strategy)) {
                independent.subscribe();
                await(() -> independent.seen.size() >= 2 * PARTITIONS, independent);
                require(independent.seen.stream().filter(value -> value.equals("0:first")).count() == PARTITIONS
                        && independent.seen.stream().filter(value -> value.equals("1:second")).count() == PARTITIONS,
                        "Independent group must read its own complete history");
            }
            System.out.println("B resumed at offset 1; independent group read offsets 0 and 1");
            verifyIdleMember(topic, group + ".surplus", strategy);
        }
    }

    private static void verifyIdleMember(String topic, String group, Class<?> strategy) {
        var members = new ArrayList<Member>();
        try {
            for (int index = 0; index <= PARTITIONS; index++) {
                var member = new Member(topic, group, strategy);
                members.add(member);
                member.subscribe();
            }
            await(() -> {
                int generation = members.getFirst().consumer.groupMetadata().generationId();
                return generation > 0 && members.stream()
                        .allMatch(member -> member.consumer.groupMetadata().generationId() == generation)
                        && members.stream().filter(member -> member.consumer.assignment().isEmpty()).count() == 1
                        && members.stream().flatMap(member -> member.consumer.assignment().stream()).distinct().count() == PARTITIONS
                        && members.stream().mapToInt(member -> member.consumer.assignment().size()).sum() == PARTITIONS;
            }, members.toArray(Member[]::new));
            System.out.printf("%s: four members joined, three partitions owned, one member idle%n", strategy.getSimpleName());
        } finally {
            members.forEach(Member::close);
        }
    }

    private static boolean distributed(Member first, Member second) {
        var a = first.consumer.assignment();
        var b = second.consumer.assignment();
        var unique = new HashSet<>(a);
        unique.addAll(b);
        return !a.isEmpty() && !b.isEmpty() && unique.size() == PARTITIONS && a.size() + b.size() == PARTITIONS;
    }

    private static void publish(KafkaProducer<String, String> producer, String topic, String value) throws Exception {
        for (int partition = 0; partition < PARTITIONS; partition++) {
            producer.send(new ProducerRecord<>(topic, partition, null, value)).get(10, TimeUnit.SECONDS);
        }
    }

    private static void await(BooleanSupplier condition, Member... members) {
        long deadline = System.nanoTime() + Duration.ofSeconds(35).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            for (var member : members) {
                for (var record : member.consumer.poll(POLL)) {
                    member.seen.add(record.offset() + ":" + record.value());
                }
            }
        }
        require(condition.getAsBoolean(), "Consumer group did not converge");
    }

    private static final class Member implements AutoCloseable, ConsumerRebalanceListener {
        private final String topic;
        private final KafkaConsumer<String, String> consumer;
        private final ArrayList<List<TopicPartition>> revoked = new ArrayList<>();
        private final Set<TopicPartition> lost = new HashSet<>();
        private final ArrayList<String> seen = new ArrayList<>();

        Member(String topic, String group, Class<?> strategy) {
            this(topic, group, Map.of("partition.assignment.strategy", strategy.getName()));
        }

        Member(String topic, String group, Map<String, String> options) {
            this.topic = topic;
            var config = new java.util.HashMap<String, Object>(Map.of("bootstrap.servers", BROKERS,
                    "group.id", group, "enable.auto.commit", false, "auto.offset.reset", "earliest"));
            config.putAll(options);
            consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
        }

        void subscribe() {
            consumer.subscribe(List.of(topic), this);
        }

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            revoked.add(List.copyOf(partitions));
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {}

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions) {
            lost.addAll(partitions);
        }

        @Override
        public void close() {
            consumer.close(Duration.ofSeconds(5));
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
