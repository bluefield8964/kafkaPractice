package lab.commerce.kafka;

import java.io.File;
import java.nio.file.Path;
import java.sql.DriverManager;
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

final class DatabaseCommitCrashLab {
    private static final int CRASH_CODE = 23;
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final String BROKERS = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092");

    static void run(boolean commitKafkaFirst) throws Exception {
        UUID id = UUID.randomUUID();
        var partition = partition(id);
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKERS, "request.timeout.ms", 5000,
                     "default.api.timeout.ms", 10000));
             var producer = new KafkaProducer<>(Map.of("bootstrap.servers", BROKERS, "max.block.ms", 10000),
                     new StringSerializer(), new StringSerializer())) {
            admin.createTopics(List.of(new NewTopic(partition.topic(), 1, (short) 1)
                    .configs(Map.of("retention.ms", "3600000")))).all().get(10, TimeUnit.SECONDS);
            try {
                producer.send(new ProducerRecord<>(partition.topic(), id.toString(), "10")).get(10, TimeUnit.SECONDS);
                try (var initial = consumer(id)) {
                    initial.commitSync(Map.of(partition, new OffsetAndMetadata(0)), WAIT);
                }

                String classpath = String.join(File.pathSeparator, location(KafkaLab.class), location(KafkaConsumer.class),
                        location(Class.forName("org.slf4j.LoggerFactory")), location(Class.forName("com.mysql.cj.jdbc.Driver")));
                String javaCommand = Path.of(System.getProperty("java.home"), "bin", "java").toString();
                var worker = new ProcessBuilder(javaCommand, "-cp", classpath, KafkaLab.class.getName(),
                        commitKafkaFirst ? "offset-crash-worker" : "db-crash-worker", id.toString()).inheritIO().start();
                try {
                    require(worker.waitFor(30, TimeUnit.SECONDS) && worker.exitValue() == CRASH_CODE,
                            "Worker did not exit at the deliberate crash point");
                } finally {
                    if (worker.isAlive()) {
                        worker.destroyForcibly();
                        worker.waitFor(5, TimeUnit.SECONDS);
                    }
                }
                if (commitKafkaFirst) {
                    verifySkippedAfterRestart(admin, id, partition);
                    return;
                }
                require(balance(id) == 10, "Database effect was not durable after worker exit");
                try (var restarted = consumer(id)) {
                    require(restarted.position(partition, WAIT) == 0, "Kafka offset advanced before the crash");
                    readFixture(restarted, id);
                    require(!apply(id), "Redelivery inserted a second inbox record");
                    restarted.commitSync(Map.of(partition, new OffsetAndMetadata(1)), WAIT);
                }
                var offsets = admin.listConsumerGroupOffsets(partition.topic()).partitionsToOffsetAndMetadata()
                        .get(10, TimeUnit.SECONDS);
                require(offsets.get(partition).offset() == 1 && balance(id) == 10, "Unexpected final offset or balance");
                System.out.println("Process halted after DB commit at offset 0; replay preserved balance 10 and committed offset 1");
            } finally {
                admin.deleteTopics(List.of(partition.topic())).all().get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static void verifySkippedAfterRestart(Admin admin, UUID id, TopicPartition partition) throws Exception {
        var offsets = admin.listConsumerGroupOffsets(partition.topic()).partitionsToOffsetAndMetadata()
                .get(10, TimeUnit.SECONDS);
        require(offsets.get(partition).offset() == 1 && balance(id) == 0,
                "Expected committed position 1 and no database effect");
        try (var restarted = consumer(id)) {
            require(restarted.position(partition, WAIT) == 1 && restarted.poll(WAIT).isEmpty(),
                    "Restart should skip the unprocessed record");
            restarted.seek(partition, 0);
            readFixture(restarted, id);
        }
        System.out.println("Process halted after Kafka commit: group restarted at 1, business balance remained 0; seek recovered the record");
    }

    static void offsetFirstCrashWorker(UUID id) throws Exception {
        try (var worker = consumer(id)) {
            readFixture(worker, id);
            worker.commitSync(Map.of(partition(id), new OffsetAndMetadata(1)), WAIT);
            Runtime.getRuntime().halt(CRASH_CODE);
        }
    }

    static void crashWorker(UUID id) throws Exception {
        try (var worker = consumer(id)) {
            readFixture(worker, id);
            require(apply(id), "Expected a new inbox entry before the crash");
            // Stop without running Kafka close hooks, after the database has committed.
            Runtime.getRuntime().halt(CRASH_CODE);
        }
    }

    private static boolean apply(UUID id) throws Exception {
        try (var database = connection()) {
            database.setAutoCommit(false);
            try (var inbox = database.prepareStatement("INSERT IGNORE INTO lab_crash_inbox (run_id) VALUES (?)");
                 var update = database.prepareStatement("""
                         INSERT INTO lab_crash_balance (run_id, balance) VALUES (?, 10)
                         ON DUPLICATE KEY UPDATE balance = balance + 10
                         """)) {
                inbox.setString(1, id.toString());
                boolean first = inbox.executeUpdate() == 1;
                if (first) {
                    update.setString(1, id.toString());
                    require(update.executeUpdate() > 0, "Balance update failed");
                }
                database.commit();
                return first;
            } catch (Exception failure) {
                database.rollback();
                throw failure;
            }
        }
    }

    private static int balance(UUID id) throws Exception {
        try (var database = connection();
             var sql = database.prepareStatement("SELECT balance FROM lab_crash_balance WHERE run_id = ?")) {
            sql.setString(1, id.toString());
            try (var rows = sql.executeQuery()) {
                return rows.next() ? rows.getInt(1) : 0;
            }
        }
    }

    private static java.sql.Connection connection() throws Exception {
        String port = System.getenv().getOrDefault("MYSQL_PORT", "13306");
        String url = System.getenv().getOrDefault("LAB_JDBC_URL", "jdbc:mysql://127.0.0.1:" + port
                + "/shop?allowPublicKeyRetrieval=true&sslMode=DISABLED&connectTimeout=3000&socketTimeout=4000");
        return DriverManager.getConnection(url, "commerce",
                System.getenv().getOrDefault("LAB_MYSQL_APP_PASSWORD", "commerce-lab"));
    }

    private static KafkaConsumer<String, String> consumer(UUID id) {
        var partition = partition(id);
        var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", BROKERS, "group.id", partition.topic(),
                "enable.auto.commit", false, "auto.offset.reset", "none"), new StringDeserializer(), new StringDeserializer());
        consumer.assign(List.of(partition));
        return consumer;
    }

    private static void readFixture(KafkaConsumer<String, String> consumer, UUID id) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            for (var record : consumer.poll(Duration.ofMillis(200))) {
                require(record.offset() == 0 && id.toString().equals(record.key()) && "10".equals(record.value()),
                        "Unexpected Kafka fixture");
                return;
            }
        }
        throw new IllegalStateException("Timed out waiting for fixture");
    }

    private static TopicPartition partition(UUID id) {
        return new TopicPartition("lab.db-crash." + id, 0);
    }

    private static String location(Class<?> type) throws Exception {
        return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
