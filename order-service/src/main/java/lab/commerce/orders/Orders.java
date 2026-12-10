package lab.commerce.orders;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Currency;
import java.util.UUID;

import lab.commerce.events.OrderCreated;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

@RestController
@RequestMapping("/orders")
public class Orders {
    private final JdbcTemplate database;
    private final ObjectMapper json;
    private final TransactionTemplate transactions;

    public Orders(JdbcTemplate database, ObjectMapper json, TransactionTemplate transactions) {
        this.database = database;
        this.json = json;
        this.transactions = transactions;
    }

    public record Request(BigDecimal amount, String currency) {}

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public OrderCreated create(@RequestBody Request request) {
        var amount = request.amount();
        if (amount == null || amount.signum() <= 0 ||
                amount.stripTrailingZeros().scale() > 2 || amount.compareTo(new BigDecimal("9999999999.99")) > 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Amount must fit positive DECIMAL(12,2)");
        }
        try {
            Currency.getInstance(request.currency());
        } catch (IllegalArgumentException | NullPointerException exception) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Currency must be an ISO 4217 code");
        }
        var event = new OrderCreated(UUID.randomUUID(), UUID.randomUUID(), amount, request.currency(), 1, Instant.now());
        // [CH09.04 / CH12.01] Commit the order and its publication intent together.
        // The connector can redeliver after a restart, so consumers must deduplicate by event ID.
        transactions.executeWithoutResult(status -> {
            database.update("INSERT INTO orders (id, amount, currency, version) VALUES (?, ?, ?, ?)",
                    event.orderId().toString(), event.amount(), event.currency(), event.version());
            database.update("INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload) VALUES (?, ?, ?, ?, ?)",
                    event.eventId().toString(), "orders", event.orderId().toString(),
                    "OrderCreated", json.writeValueAsString(event));
        });
        return event;
    }

    public record OrderStatus(String state, String payment, String inventory) {}

    @GetMapping("/{id}/status")
    public OrderStatus status(@PathVariable UUID id) {
        return database.query("""
                SELECT COALESCE(s.state, 'PENDING') AS state, p.outcome AS payment, i.outcome AS inventory
                FROM orders o
                LEFT JOIN order_saga s ON s.order_id = o.id
                LEFT JOIN saga_actions p ON p.order_id = o.id AND p.action = 'payment'
                LEFT JOIN saga_actions i ON i.order_id = o.id AND i.action = 'inventory'
                WHERE o.id = ?
                """, (row, index) -> new OrderStatus(row.getString("state"), row.getString("payment"),
                row.getString("inventory")), id.toString()).stream().findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown order"));
    }
}
