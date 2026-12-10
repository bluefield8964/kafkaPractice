package lab.commerce.streams;

import java.time.Duration;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.WindowedSerdes;
import org.apache.kafka.streams.state.Stores;

final class EventTimeLab {
    static final String ORDERS = "lab.event-time.orders";
    static final String CUSTOMERS = "lab.event-time.customers";
    static final String PAYMENTS = "lab.event-time.payments";
    static final String WINDOWS = "lab.event-time.windows";
    static final String ENRICHED = "lab.event-time.enriched";
    static final String MATCHED = "lab.event-time.matched";
    static final String TIERS = "lab.event-time.tiers";
    static final String CATALOG = "lab.event-time.catalog";
    static final String TABLE_JOIN = "lab.event-time.customer-view";
    static final String GLOBAL_JOIN = "lab.event-time.catalog-enriched";
    static final Duration SIZE = Duration.ofSeconds(10);
    static final Duration GRACE = Duration.ofSeconds(2);

    private EventTimeLab() {}

    static Topology topology() {
        var builder = new StreamsBuilder();
        var text = Serdes.String();
        var orders = builder.stream(ORDERS, Consumed.with(text, text));
        var customers = builder.table(CUSTOMERS, Consumed.with(text, text),
                Materialized.<String, String>as(Stores.inMemoryKeyValueStore("event-time-customers"))
                        .withKeySerde(text).withValueSerde(text));
        var payments = builder.stream(PAYMENTS, Consumed.with(text, text));

        // [CH10] The timestamp on the Kafka record selects the window, not the arrival time.
        orders.groupByKey(Grouped.with(text, text))
                .windowedBy(TimeWindows.ofSizeAndGrace(SIZE, GRACE))
                .count(Materialized.as(Stores.inMemoryWindowStore("event-time-counts", SIZE.plus(GRACE), SIZE, false)))
                .toStream()
                .to(WINDOWS, Produced.with(WindowedSerdes.timeWindowedSerdeFrom(String.class, SIZE.toMillis()), Serdes.Long()));

        orders.leftJoin(customers, (order, customer) -> order + ":" + (customer == null ? "unknown" : customer))
                .to(ENRICHED, Produced.with(text, text));

        var tiers = builder.table(TIERS, Consumed.with(text, text),
                Materialized.<String, String>as(Stores.inMemoryKeyValueStore("event-time-tiers"))
                        .withKeySerde(text).withValueSerde(text));
        customers.join(tiers, (customer, tier) -> customer + ":" + tier)
                .toStream().to(TABLE_JOIN, Produced.with(text, text));

        var catalog = builder.globalTable(CATALOG, Consumed.with(text, text),
                Materialized.<String, String>as(Stores.inMemoryKeyValueStore("event-time-catalog"))
                        .withKeySerde(text).withValueSerde(text));
        // The lookup key can differ from the stream key because the global table is fully replicated.
        orders.join(catalog, (orderId, sku) -> sku, (sku, product) -> sku + ":" + product)
                .to(GLOBAL_JOIN, Produced.with(text, text));

        var joinSpan = Duration.ofSeconds(5);
        var joinStores = StreamJoined.<String, String, String>with(
                        Stores.inMemoryWindowStore("event-time-order-join", SIZE.plus(GRACE), SIZE, true),
                        Stores.inMemoryWindowStore("event-time-payment-join", SIZE.plus(GRACE), SIZE, true))
                .withKeySerde(text).withValueSerde(text).withOtherValueSerde(text);
        orders.join(payments, (order, payment) -> order + ":" + payment,
                        JoinWindows.ofTimeDifferenceAndGrace(joinSpan, GRACE), joinStores)
                .to(MATCHED, Produced.with(text, text));
        return builder.build();
    }
}
