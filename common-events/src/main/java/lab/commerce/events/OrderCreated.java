package lab.commerce.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record OrderCreated(UUID eventId, UUID orderId, BigDecimal amount, String currency, long version, Instant occurredAt) {}
