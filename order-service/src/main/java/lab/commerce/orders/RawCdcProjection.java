package lab.commerce.orders;

import java.math.BigDecimal;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
class RawCdcProjection {
    private final JdbcTemplate database;
    private final ObjectMapper json;

    RawCdcProjection(JdbcTemplate database, ObjectMapper json) {
        this.database = database;
        this.json = json;
    }

    @KafkaListener(topics = "mysql.shop.orders", groupId = "commerce-raw-cdc-projection")
    void project(ConsumerRecord<String, String> record) {
        var value = record.value();
        if (value == null) {
            return;
        }
        var event = json.readTree(value);
        // [CH11.4] Snapshot, insert and update events carry the new row. A delete carries the old key.
        // Reapplying the same row or delete is safe when Kafka redelivers after the database commit.
        switch (event.required("op").stringValue()) {
            case "r", "c", "u" -> {
                var row = event.required("after");
                database.update("""
                        INSERT INTO order_projection (id, amount, currency, version) VALUES (?, ?, ?, ?) AS incoming
                        ON DUPLICATE KEY UPDATE amount = incoming.amount, currency = incoming.currency, version = incoming.version
                        """, row.required("id").stringValue(),
                        new BigDecimal(row.required("amount").stringValue()),
                        row.required("currency").stringValue(), row.required("version").longValue());
            }
            case "d" -> database.update("DELETE FROM order_projection WHERE id = ?",
                    event.required("before").required("id").stringValue());
            default -> throw new IllegalArgumentException("Unexpected CDC operation");
        }
    }
}
