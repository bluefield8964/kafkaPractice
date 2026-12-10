package lab.commerce.orders;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

@RestController
@RequestMapping("/lab/reliability")
class ReliabilityReplay {
    private final ReliabilityTransport lab;
    private final ObjectMapper json;

    ReliabilityReplay(ReliabilityTransport lab, ObjectMapper json) {
        this.lab = lab;
        this.json = json;
    }

    record ReplayResult(UUID eventId, int partition, long offset) {}

    @PostMapping("/replay/{partition}/{offset}")
    ReplayResult replay(@PathVariable int partition, @PathVariable long offset) throws Exception {
        if (partition < 0 || partition >= 3 || offset < 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid lab partition or offset");
        }
        var record = readDeadLetter(new TopicPartition(ReliabilityTransport.DLT, partition), offset);
        var origin = record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC);
        if (origin == null || !ReliabilityTransport.INPUT.equals(new String(origin.value(), StandardCharsets.UTF_8))
                || record.headers().lastHeader(ReliabilityTransport.REPLAYED) != null) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Record cannot be replayed");
        }
        UUID eventId;
        try {
            eventId = UUID.fromString(record.key());
        } catch (IllegalArgumentException | NullPointerException failure) {
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY, "Dead letter requires a UUID key");
        }
        // [CH07.03] Repair the lab payload while preserving its identity and original partition.
        // The processing ledger makes a repeated replay request safe for the database effect.
        var fixed = new ReliabilityLab.Message(eventId, "ok");
        var output = new ProducerRecord<>(ReliabilityTransport.INPUT, partition, eventId.toString(),
                json.writeValueAsBytes(fixed));
        output.headers().add(ReliabilityTransport.REPLAYED, new byte[]{1});
        var published = lab.publisher().send(output).get(12, TimeUnit.SECONDS);
        return new ReplayResult(eventId, published.getRecordMetadata().partition(), published.getRecordMetadata().offset());
    }

    private org.apache.kafka.clients.consumer.ConsumerRecord<String, byte[]> readDeadLetter(
            TopicPartition partition, long offset) {
        var consumer = new KafkaConsumer<>(lab.consumerProperties(), new StringDeserializer(), new ByteArrayDeserializer());
        try {
            consumer.assign(List.of(partition));
            consumer.seek(partition, offset);
            long deadline = System.nanoTime() + Duration.ofSeconds(4).toNanos();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    if (record.offset() == offset) {
                        return record;
                    }
                    if (record.offset() > offset) {
                        throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Dead letter offset is unavailable");
                    }
                }
            }
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Dead letter offset is unavailable");
        } finally {
            consumer.close(Duration.ofSeconds(1));
        }
    }
}
