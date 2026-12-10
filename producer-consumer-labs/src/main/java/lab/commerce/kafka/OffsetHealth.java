package lab.commerce.kafka;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;

final class OffsetHealth {
    private OffsetHealth() {}

    enum Status { HEALTHY, LOW_HEADROOM, EXPIRED, AHEAD_OF_LOG, NO_COMMIT }

    static Status classify(Long committed, long start, long end, long threshold) {
        if (committed == null) {
            return Status.NO_COMMIT;
        }
        if (committed < start) {
            return Status.EXPIRED;
        }
        if (committed > end) {
            return Status.AHEAD_OF_LOG;
        }
        // A caught-up partition has no pending backlog that retention could discard.
        if (committed < end && committed - start <= threshold) {
            return Status.LOW_HEADROOM;
        }
        return Status.HEALTHY;
    }

    static void run(String topic, String group, long threshold) throws Exception {
        if (threshold < 0) {
            throw new IllegalArgumentException("Threshold must be nonnegative");
        }
        String brokers = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");
        try (var admin = Admin.create(Map.of("bootstrap.servers", brokers, "request.timeout.ms", 5000,
                "default.api.timeout.ms", 10000))) {
            if (sample(admin, topic, group, threshold).values().stream().anyMatch(status -> status != Status.HEALTHY)) {
                throw new IllegalStateException("One or more partitions need offset or retention review");
            }
        }
    }

    static void watch(String topic, String group, long threshold, int intervalSeconds, int samples) throws Exception {
        if (threshold < 0 || intervalSeconds < 1 || samples < 0) {
            throw new IllegalArgumentException("Expected a nonnegative threshold and sample count, and a positive interval");
        }
        String brokers = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");
        try (var admin = Admin.create(Map.of("bootstrap.servers", brokers, "request.timeout.ms", 5000,
                "default.api.timeout.ms", 10000))) {
            var previous = new LinkedHashMap<TopicPartition, Status>();
            for (long index = 1; samples == 0 || index <= samples; index++) {
                System.out.printf("sample=%d at=%s%n", index, java.time.Instant.now());
                var current = sample(admin, topic, group, threshold);
                current.forEach((partition, status) -> {
                    Status before = previous.get(partition);
                    if (before != status) {
                        String event = status == Status.HEALTHY
                                ? (before == null ? "BASELINE" : "RECOVERED") : "ALERT";
                        System.out.printf("%s partition=%s from=%s to=%s%n", event, partition, before, status);
                    }
                });
                previous.clear();
                previous.putAll(current);
                if (samples == 0 || index < samples) {
                    TimeUnit.SECONDS.sleep(intervalSeconds);
                }
            }
        }
    }

    static Map<TopicPartition, Status> sample(Admin admin, String topic, String group, long threshold) throws Exception {
    var metadata = admin.describeTopics(java.util.List.of(topic)).allTopicNames().get(10, TimeUnit.SECONDS);
    var starts = new LinkedHashMap<TopicPartition, OffsetSpec>();
    var ends = new LinkedHashMap<TopicPartition, OffsetSpec>();
    for (var partition : metadata.get(topic).partitions()) {
        var tp = new TopicPartition(topic, partition.partition());
        starts.put(tp, OffsetSpec.earliest());
        ends.put(tp, OffsetSpec.latest());
    }

    var commits = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
    var beginning = admin.listOffsets(starts).all().get(10, TimeUnit.SECONDS);
    var ending = admin.listOffsets(ends).all().get(10, TimeUnit.SECONDS);
    var statuses = new LinkedHashMap<TopicPartition, Status>();
    for (var partition : starts.keySet()) {
        long start = beginning.get(partition).offset();
        long end = ending.get(partition).offset();
        Long committed = commits.containsKey(partition) ? commits.get(partition).offset() : null;
        Status status = classify(committed, start, end, threshold);
        statuses.put(partition, status);
        System.out.printf("%s group=%s commit=%s start=%d end=%d headroom=%s status=%s%n",
                partition, group, committed, start, end,
                committed == null ? "unknown" : Long.toString(committed - start), status);
    }
        return statuses;
    }
}
