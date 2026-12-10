package lab.commerce.orders;

import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnProperty(name = "lab.payment.reconciliation.enabled", havingValue = "true")
class PaymentReconciliationSchedule {
    private static final Logger LOG = LoggerFactory.getLogger(PaymentReconciliationSchedule.class);

    private final JdbcTemplate database;
    private final PaymentOutcomeLab payment;

    PaymentReconciliationSchedule(JdbcTemplate database, PaymentOutcomeLab payment) {
        this.database = database;
        this.payment = payment;
    }

    @Scheduled(fixedDelayString = "${lab.payment.reconciliation.delay-ms:5000}")
    void reconcilePending() {
        var keys = database.query("""
                SELECT payment_key FROM lab_payment_intent
                WHERE state = 'PENDING'
                ORDER BY payment_key
                LIMIT 50
                """, (row, index) -> UUID.fromString(row.getString("payment_key")));
        for (UUID key : keys) {
            try {
                payment.reconcile(key);
            } catch (RuntimeException failure) {
                LOG.warn("Payment reconciliation failed for {}", key, failure);
            }
        }
    }
}
