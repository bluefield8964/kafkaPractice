package lab.commerce.kafka;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

final class OffsetLookupLab {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    static void run() throws Exception {
        String bootstrap = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");
        String topic = "lab.offset.lookup." + UUID.randomUUID();
        String group = topic + ".checkpoint";
        var first = new TopicPartition(topic, 0);
        var second = new TopicPartition(topic, 1);
        long now = System.currentTimeMillis();
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1)
                    .configs(Map.of("message.timestamp.type", "CreateTime")))).all().get(10, TimeUnit.SECONDS);
            try {
                try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap),
                        new StringSerializer(), new StringSerializer())) {
                    producer.send(new ProducerRecord<>(topic, 0, now - 3000, "order-a", "created")).get(10, TimeUnit.SECONDS);
                    producer.send(new ProducerRecord<>(topic, 0, now - 1000, "order-a", "paid")).get(10, TimeUnit.SECONDS);
                    producer.send(new ProducerRecord<>(topic, 1, now - 500, "order-b", "created")).get(10, TimeUnit.SECONDS);
                }
                try (var reader = reader(bootstrap, group, "earliest")) {
                    var partitions = List.of(first, second);
                    reader.assign(partitions);
                    require(reader.position(first, TIMEOUT) == 0, "Fresh earliest group must start at 0");
                    require(reader.beginningOffsets(partitions, TIMEOUT).equals(Map.of(first, 0L, second, 0L)),
                            "Expected independent beginnings");
                    require(reader.endOffsets(partitions, TIMEOUT).equals(Map.of(first, 2L, second, 1L)),
                            "Expected independent ends");
                    var located = reader.offsetsForTimes(Map.of(first, now - 2000, second, now - 2000), TIMEOUT);
                    require(located.get(first).offset() == 1 && located.get(first).timestamp() == now - 1000
                                    && located.get(second).offset() == 0 && located.get(second).timestamp() == now - 500,
                            "Timestamp lookup did not return each partition's first qualifying record");
                    require(reader.offsetsForTimes(Map.of(first, now), TIMEOUT).get(first) == null,
                            "Query after last record must return null");
                    reader.pause(List.of(second));
                    reader.seek(first, located.get(first).offset());
                    expectPaid(reader, first);
                    reader.commitSync(Map.of(first, new OffsetAndMetadata(1)), TIMEOUT);
                    reader.seek(first, 1);
                    expectPaid(reader, first);
                }
                for (String reset : List.of("earliest", "latest")) {
                    try (var resumed = reader(bootstrap, group, reset)) {
                        resumed.assign(List.of(first));
                        require(resumed.position(first, TIMEOUT) == 1, reset + " overrode committed position");
                        expectPaid(resumed, first);
                    }
                }
                try (var fresh = reader(bootstrap, topic + ".new", "latest")) {
                    fresh.assign(List.of(first));
                    require(fresh.position(first, TIMEOUT) == 2, "Fresh latest group must start at the end");
                }
                System.out.println("Offset lookup: starts 0/0, ends 2/1, timestamp offsets 1/0, seek replay passed; saved 1 wins over reset");
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static KafkaConsumer<String, String> reader(String bootstrap, String group, String reset) {
        return new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap, "group.id", group,
                "enable.auto.commit", false, "auto.offset.reset", reset),
                new StringDeserializer(), new StringDeserializer());
    }

    private static void expectPaid(KafkaConsumer<String, String> reader, TopicPartition partition) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            var records = reader.poll(Duration.ofMillis(200)).records(partition);
            if (!records.isEmpty()) {
                require(records.size() == 1 && records.getFirst().offset() == 1
                        && records.getFirst().value().equals("paid"), "Unexpected records: " + records);
                return;
            }
        }
        throw new IllegalStateException("Expected a record at offset 1");
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
