package lab.commerce.orders;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class OrderObservers {
    private static final Logger LOG = LoggerFactory.getLogger(OrderObservers.class);

    // [CH01.01 / CH03.01] Independent groups track their own offsets for the same event stream.
    // These observers log delivery so a replay has no external side effects.
    @KafkaListener(topics = "commerce.orders.events", groupId = "commerce-order-observer")
    void observeOrder(ConsumerRecord<String, String> record) {
        LOG.info("order observer: key={} partition={} offset={}", record.key(), record.partition(), record.offset());
    }

    @KafkaListener(topics = "commerce.orders.events", groupId = "commerce-audit-observer")
    void observeAudit(ConsumerRecord<String, String> record) {
        LOG.info("audit observer: key={} partition={} offset={}", record.key(), record.partition(), record.offset());
    }
}
