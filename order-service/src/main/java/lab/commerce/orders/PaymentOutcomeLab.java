package lab.commerce.orders;

import java.math.BigDecimal;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/lab/payment-outcome")
class PaymentOutcomeLab {
    private static final BigDecimal FIXTURE_AMOUNT = new BigDecimal("42.00");
    private final JdbcTemplate database;

    PaymentOutcomeLab(JdbcTemplate database) {
        this.database = database;
    }

    record Receipt(String state) {}

    @KafkaListener(topics = "lab.dossier.payment-unknown", groupId = "lab-dossier-payment",
            properties = "allow.auto.create.topics=false")
    void submit(ConsumerRecord<String, String> record) {
        String key = UUID.fromString(record.key()).toString();
        if (!"charge".equals(record.value())) {
            throw new IllegalArgumentException("Expected charge fixture");
        }
        // [CH07.01/CH12.B] Persist the intent before the separately committed provider effect.
        // On redelivery, leave an existing intent for reconciliation instead of issuing a new charge.
        int created = database.update("INSERT IGNORE INTO lab_payment_intent (payment_key, state) VALUES (?, 'PENDING')", key);
        if (created == 1) {
            try {
                debit(key);
                settleKnownOutcome(key);
            } catch (ResponseLost expected) {
                // A timeout cannot distinguish a missing request from a committed debit.
            }
        }
    }

    @GetMapping("/{key}")
    Receipt status(@PathVariable UUID key) {
        return database.query("SELECT state FROM lab_payment_intent WHERE payment_key = ?",
                (row, index) -> new Receipt(row.getString("state")), key.toString()).stream().findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown payment intent"));
    }

    @PostMapping("/{key}/reconcile")
    Receipt reconcile(@PathVariable UUID key) {
        Receipt current = status(key);
        if (!"PENDING".equals(current.state())) {
            return current;
        }
        String id = key.toString();
        // Query first. If the request never reached the mock, retry with the same provider key.
        if (!providerHasDebit(id)) {
            try {
                debit(id);
            } catch (ResponseLost expected) {
                // Re-check the provider rather than assuming the result of the timed-out call.
            }
        }
        settleKnownOutcome(id);
        return status(key);
    }

    private boolean providerHasDebit(String key) {
        return database.queryForObject("SELECT EXISTS (SELECT 1 FROM lab_provider_debit WHERE payment_key = ?)",
                Boolean.class, key);
    }

    private void debit(String key) throws ResponseLost {
        int inserted = database.update("""
                INSERT IGNORE INTO lab_provider_debit (payment_key, amount)
                SELECT ?, ? WHERE NOT EXISTS (
                    SELECT 1 FROM lab_provider_rejection WHERE payment_key = ?
                )
                """, key, FIXTURE_AMOUNT, key);
        if (inserted == 1) {
            // The simulated provider commits before the caller loses the response.
            throw new ResponseLost();
        }
    }

    private void settleKnownOutcome(String key) {
        database.update("""
                UPDATE lab_payment_intent
                SET state = CASE
                    WHEN EXISTS (SELECT 1 FROM lab_provider_debit WHERE payment_key = ?) THEN 'CONFIRMED'
                    WHEN EXISTS (SELECT 1 FROM lab_provider_rejection WHERE payment_key = ?) THEN 'REJECTED'
                    ELSE 'PENDING'
                END
                WHERE payment_key = ? AND state = 'PENDING'
                """, key, key, key);
    }

    private static final class ResponseLost extends Exception {}
}
