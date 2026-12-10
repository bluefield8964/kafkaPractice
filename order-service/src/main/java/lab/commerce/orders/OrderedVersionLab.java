package lab.commerce.orders;

import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
class OrderedVersionLab {
    private final JdbcTemplate database;
    private final TransactionTemplate transactions;

    OrderedVersionLab(JdbcTemplate database, TransactionTemplate transactions) {
        this.database = database;
        this.transactions = transactions;
    }

    @KafkaListener(topics = "${lab.ordered.topic:lab.dossier.ordered}", groupId = "${lab.ordered.group:lab-dossier-ordered}",
            properties = {"allow.auto.create.topics=false",
                    "metadata.max.age.ms=${lab.ordered.metadata-max-age-ms:300000}"},
            autoStartup = "${lab.ordered.auto-startup:${spring.kafka.listener.auto-startup:true}}")
    void receive(ConsumerRecord<String, String> record) {
        String key = UUID.fromString(record.key()).toString();
        long version = Long.parseLong(record.value());
        if (version < 1 || version == Long.MAX_VALUE) {
            throw new IllegalArgumentException("Expected a positive event version below Long.MAX_VALUE");
        }

        // [CH07.05] Serialize work per key across consumers, including keys moved by topic expansion.
        // A Kafka redelivery after the database commit finds the existing version and is harmless.
        transactions.executeWithoutResult(status -> {
            database.update("""
                    INSERT INTO lab_ordered_state (aggregate_id) VALUES (?)
                    ON DUPLICATE KEY UPDATE aggregate_id = aggregate_id
                    """, key);
            long current = database.queryForObject("""
                    SELECT applied_version FROM lab_ordered_state WHERE aggregate_id = ? FOR UPDATE
                    """, Long.class, key);
            if (version <= current) {
                return;
            }
            database.update("""
                    INSERT INTO lab_ordered_event (aggregate_id, event_version) VALUES (?, ?)
                    ON DUPLICATE KEY UPDATE event_version = event_version
                    """, key, version);
            long next = current + 1;
            while (database.update("""
                    UPDATE lab_ordered_event SET applied = TRUE
                    WHERE aggregate_id = ? AND event_version = ? AND applied = FALSE
                    """, key, next) == 1) {
                next++;
            }
            if (next > current + 1) {
                database.update("UPDATE lab_ordered_state SET applied_version = ? WHERE aggregate_id = ?", next - 1, key);
            }
        });
    }
}
