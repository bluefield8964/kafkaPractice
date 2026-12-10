package lab.commerce.orders;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
class ReliabilityLab {
    private final JdbcTemplate database;
    private final ObjectMapper json;

    ReliabilityLab(JdbcTemplate database, ObjectMapper json) {
        this.database = database;
        this.json = json;
    }

    record Message(UUID eventId, String mode) {}

    static final class PoisonMessage extends RuntimeException {
        PoisonMessage(String message, Exception cause) { super(message, cause); }
        PoisonMessage(String message) { super(message); }
    }

    @KafkaListener(topics = "${lab.reliability.input:lab.reliability.input}",
            groupId = "${lab.reliability.group:lab-reliability-worker}", containerFactory = "reliabilityFactory",
            properties = "allow.auto.create.topics=false",
            autoStartup = "${lab.reliability.auto-startup:${spring.kafka.listener.auto-startup:true}}")
    void handle(ConsumerRecord<String, byte[]> record, @Header(name = KafkaHeaders.DELIVERY_ATTEMPT, required = false) Integer attempt) {
        Message input;
        try {
            input = json.readValue(StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(record.value())).toString(), Message.class);
        } catch (Exception failure) {
            throw new PoisonMessage("Invalid UTF-8 or JSON payload", failure);
        }
        if (input == null || input.eventId() == null || !input.eventId().toString().equals(record.key()) || input.mode() == null) {
            throw new PoisonMessage("Event ID must match the record key and mode is required");
        }
        if ("poison".equals(input.mode())) {
            throw new PoisonMessage("Unrecoverable lab message");
        }
        if ("transient".equals(input.mode()) && (attempt == null || attempt < 3)) {
            throw new IllegalStateException("Simulated temporary failure");
        }
        if (!"ok".equals(input.mode()) && !"transient".equals(input.mode())) {
            throw new PoisonMessage("Unknown lab mode");
        }
        database.update("INSERT INTO lab_reliability_processed (event_id) VALUES (?) ON DUPLICATE KEY UPDATE event_id = event_id",
                input.eventId().toString());
    }

}
