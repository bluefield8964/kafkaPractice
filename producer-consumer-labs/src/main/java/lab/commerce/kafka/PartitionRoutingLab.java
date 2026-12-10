package lab.commerce.kafka;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.AppInfoParser;

public final class PartitionRoutingLab {
    static void run() throws Exception {
        String bootstrap = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");
        String topic = "lab.routing." + UUID.randomUUID();
        String key = "order-42";
        int defaultPartition = hash(new StringSerializer().serialize(topic, key), 3);
        int customPartition = (defaultPartition + 1) % 3;
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1))).all().get(10, TimeUnit.SECONDS);
            try (var standard = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap,
                         "linger.ms", 1000, "partitioner.adaptive.partitioning.enable", false),
                         new StringSerializer(), new StringSerializer());
                 var custom = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap,
                         "partitioner.class", ShiftedKeyPartitioner.class.getName()),
                         new StringSerializer(), new StringSerializer())) {
                var first = standard.send(new ProducerRecord<>(topic, key, "first")).get(10, TimeUnit.SECONDS);
                var second = standard.send(new ProducerRecord<>(topic, key, "second")).get(10, TimeUnit.SECONDS);
                var shifted = custom.send(new ProducerRecord<>(topic, key, "custom")).get(10, TimeUnit.SECONDS);
                var explicit = custom.send(new ProducerRecord<>(topic, defaultPartition, key, "explicit"))
                        .get(10, TimeUnit.SECONDS);
                if (first.partition() != defaultPartition || second.partition() != defaultPartition
                        || first.offset() != 0 || second.offset() != 1
                        || shifted.partition() != customPartition || shifted.offset() != 0
                        || explicit.partition() != defaultPartition || explicit.offset() != 2) {
                    throw new IllegalStateException("Unexpected routing or offsets");
                }
                var pending = new ArrayList<Future<RecordMetadata>>();
                for (int i = 0; i < 9; i++) {
                    pending.add(standard.send(new ProducerRecord<>(topic, null, "unkeyed-" + i)));
                }
                var noKeyPartitions = new ArrayList<Integer>();
                for (var send : pending) {
                    noKeyPartitions.add(send.get(10, TimeUnit.SECONDS).partition());
                }
                if (java.util.stream.IntStream.range(1, noKeyPartitions.size()).noneMatch(
                        i -> noKeyPartitions.get(i).equals(noKeyPartitions.get(i - 1)))) {
                    throw new IllegalStateException("No adjacent unkeyed records shared a partition: " + noKeyPartitions);
                }
                System.out.printf("Client %s: default p%d offsets 0,1; custom p%d offset 0; explicit p%d offset 2; unkeyed burst %s%n",
                        AppInfoParser.getVersion(), defaultPartition, customPartition, defaultPartition, noKeyPartitions);
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static int hash(byte[] key, int count) {
        return Utils.toPositive(Utils.murmur2(key)) % count;
    }

    public static final class ShiftedKeyPartitioner implements Partitioner {
        @Override
        public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
            int count = cluster.partitionCountForTopic(topic);
            return keyBytes == null ? 0 : (hash(keyBytes, count) + 1) % count;
        }

        @Override
        public void configure(Map<String, ?> configs) {}

        @Override
        public void close() {}
    }
}
