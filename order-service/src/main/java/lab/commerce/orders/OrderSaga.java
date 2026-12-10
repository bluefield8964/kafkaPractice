package lab.commerce.orders;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

import lab.commerce.events.OrderAction;
import lab.commerce.events.OrderCreated;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

@Component
class OrderSaga {
    private final JdbcTemplate database;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;

    OrderSaga(JdbcTemplate database, TransactionTemplate transactions, ObjectMapper json) {
        this.database = database;
        this.transactions = transactions;
        this.json = json;
    }

    @KafkaListener(topics = "commerce.orders.events", groupId = "commerce-payment")
    void pay(String value) {
        var event = json.readValue(value, OrderCreated.class);
        recordAction(event, "payment", "payments", event.amount().compareTo(new BigDecimal("5000")) <= 0);
    }

    @KafkaListener(topics = "commerce.orders.events", groupId = "commerce-inventory")
    void reserve(String value) {
        var event = json.readValue(value, OrderCreated.class);
        recordAction(event, "inventory", "inventory", event.amount().compareTo(new BigDecimal("1000")) <= 0);
    }

    private void recordAction(OrderCreated event, String action, String route, boolean accepted) {
        transactions.executeWithoutResult(status -> {
            String order = event.orderId().toString();
            String source = event.eventId().toString();
            String outcome = accepted ? "ACCEPTED" : "REJECTED";
            // [CH06.03] The unique order/action key also protects against repeated event IDs.
            database.update("""
                    INSERT INTO saga_actions (order_id, action, source_event, outcome) VALUES (?, ?, ?, ?)
                    ON DUPLICATE KEY UPDATE order_id = order_id
                    """, order, action, source, outcome);
            var existing = database.queryForObject("""
                    SELECT source_event FROM saga_actions WHERE order_id = ? AND action = ?
                    """, String.class, order, action);
            if (!source.equals(existing)) {
                return;
            }
            // A deterministic result ID makes outbox insertion safe across retries.
            var resultId = UUID.nameUUIDFromBytes((source + ":" + action).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            var result = new OrderAction(resultId, event.orderId(), outcome);
            database.update("""
                    INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload)
                    VALUES (?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE id = id
                    """, resultId.toString(), route, order, "OrderAction", json.writeValueAsString(result));
        });
    }

    @KafkaListener(topics = "commerce.payments.events", groupId = "commerce-saga")
    void paymentResult(String value) {
        applyResult(json.readValue(value, OrderAction.class), true);
    }

    @KafkaListener(topics = "commerce.inventory.events", groupId = "commerce-saga")
    void inventoryResult(String value) {
        applyResult(json.readValue(value, OrderAction.class), false);
    }

    private void applyResult(OrderAction event, boolean payment) {
        transactions.executeWithoutResult(status -> {
            String order = event.orderId().toString();
            database.update("INSERT INTO order_saga (order_id) VALUES (?) ON DUPLICATE KEY UPDATE order_id = order_id", order);
            String sql = payment
                    ? "UPDATE order_saga SET payment = COALESCE(payment, ?) WHERE order_id = ?"
                    : "UPDATE order_saga SET inventory = COALESCE(inventory, ?) WHERE order_id = ?";
            database.update(sql, event.outcome(), order);
            Map<String, Object> saga = database.queryForMap(
                    "SELECT payment, inventory, state FROM order_saga WHERE order_id = ? FOR UPDATE", order);
            if (saga.get("payment") == null || saga.get("inventory") == null || !"PENDING".equals(saga.get("state"))) {
                return;
            }
            boolean confirmed = "ACCEPTED".equals(saga.get("payment")) && "ACCEPTED".equals(saga.get("inventory"));
            if (!confirmed) {
                // [CH12.01] This lab models compensation as a local database transition.
                // A separate payment provider would need its own idempotent compensation command.
                database.update("UPDATE saga_actions SET outcome = 'REVERSED' WHERE order_id = ? AND outcome = 'ACCEPTED'", order);
            }
            database.update("UPDATE order_saga SET state = ? WHERE order_id = ?", confirmed ? "CONFIRMED" : "CANCELLED", order);
        });
    }
}
