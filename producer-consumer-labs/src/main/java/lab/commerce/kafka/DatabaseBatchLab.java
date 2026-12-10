package lab.commerce.kafka;

import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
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

final class DatabaseBatchLab {
    private static final int RECORDS = 100;
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    static void run() throws Exception {
        String bootstrap = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");
        String topic = "lab.db.batch." + UUID.randomUUID();
        var partition = new TopicPartition(topic, 0);
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
            try {
                try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap),
                        new StringSerializer(), new StringSerializer())) {
                    for (int i = 0; i < RECORDS; i++) {
                        producer.send(new ProducerRecord<>(topic, "order", "event-" + i)).get(10, TimeUnit.SECONDS);
                    }
                }
                verify(admin, bootstrap, partition, 1);
                verify(admin, bootstrap, partition, 20);
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static void verify(Admin admin, String bootstrap, TopicPartition partition, int batchSize) throws Exception {
        String runId = UUID.randomUUID().toString();
        String group = partition.topic() + ".size-" + batchSize;
        try (var db = BackpressureLab.connection();
             var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap, "group.id", group,
                     "enable.auto.commit", false), new StringDeserializer(), new StringDeserializer())) {
            reader.assign(List.of(partition));
            reader.seek(partition, 0);
            var fetched = new ArrayList<Long>();
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (fetched.size() < RECORDS && System.nanoTime() < deadline) {
                reader.poll(Duration.ofMillis(200)).forEach(record -> fetched.add(record.offset()));
            }
            if (!fetched.equals(java.util.stream.LongStream.range(0, RECORDS).boxed().toList())) {
                throw new IllegalStateException("Unexpected source offsets: " + fetched);
            }
            try {
                db.setAutoCommit(false);
                int commits = 0;
                long started = System.nanoTime();
                try (var insert = db.prepareStatement(
                        "INSERT INTO lab_backpressure_result (run_id, event_offset) VALUES (?, ?)")) {
                    for (int index = 0; index < fetched.size(); index += batchSize) {
                        int end = Math.min(index + batchSize, fetched.size());
                        for (long offset : fetched.subList(index, end)) {
                            insert.setString(1, runId);
                            insert.setLong(2, offset);
                            if (batchSize == 1) {
                                insert.executeUpdate();
                            } else {
                                insert.addBatch();
                            }
                        }
                        if (batchSize > 1) {
                            insert.executeBatch();
                        }
                        db.commit();
                        commits++;
                        reader.commitSync(Map.of(partition, new OffsetAndMetadata(end)), TIMEOUT);
                    }
                }
                long elapsed = Duration.ofNanos(System.nanoTime() - started).toMillis();
                var saved = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                        .get(10, TimeUnit.SECONDS).get(partition);
                if (saved.offset() != RECORDS || !readLedger(db, runId).equals(fetched)
                        || commits != (RECORDS + batchSize - 1) / batchSize) {
                    throw new IllegalStateException("DB ledger or Kafka checkpoint differs from input");
                }
                System.out.printf("batch=%d rows=%d DB commits=%d Kafka checkpoints=%d saved=%d elapsed=%d ms%n",
                        batchSize, RECORDS, commits, commits, saved.offset(), elapsed);
            } finally {
                db.rollback();
                db.setAutoCommit(true);
                try (var delete = db.prepareStatement("DELETE FROM lab_backpressure_result WHERE run_id = ?")) {
                    delete.setString(1, runId);
                    delete.executeUpdate();
                }
            }
        }
    }

    private static List<Long> readLedger(Connection db, String runId) throws Exception {
        var offsets = new ArrayList<Long>();
        try (var lookup = db.prepareStatement(
                "SELECT event_offset FROM lab_backpressure_result WHERE run_id = ? ORDER BY event_offset")) {
            lookup.setString(1, runId);
            try (var rows = lookup.executeQuery()) {
                while (rows.next()) {
                    offsets.add(rows.getLong(1));
                }
            }
        }
        return offsets;
    }
}
