package lab.commerce.events;

import java.util.UUID;

public record OrderAction(UUID eventId, UUID orderId, String outcome) {}
