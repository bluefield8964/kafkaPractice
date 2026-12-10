package lab.commerce.streams;

import java.util.List;
import java.util.Properties;

import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.WindowedSerdes;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventTimeLabTest {
    @Test
    void tumblingWindowsAcceptLateEventsOnlyBeforeTheGraceBoundary() {
        try (var driver = driver()) {
            var input = input(driver, EventTimeLab.ORDERS);
            var output = driver.createOutputTopic(EventTimeLab.WINDOWS,
                    WindowedSerdes.timeWindowedSerdeFrom(String.class, EventTimeLab.SIZE.toMillis()).deserializer(),
                    new LongDeserializer());
            input.pipeInput("customer", "first", 1_000L);
            input.pipeInput("clock", "advance", 11_000L);
            input.pipeInput("customer", "late-but-allowed", 8_000L);
            input.pipeInput("clock", "close-first-window", 13_000L);
            input.pipeInput("customer", "too-late", 9_000L);
            input.pipeInput("customer", "second-window", 10_000L);

            var customer = output.readKeyValuesToList().stream().filter(item -> item.key.key().equals("customer")).toList();
            assertEquals(List.of(0L, 0L, 10_000L), customer.stream().map(item -> item.key.window().start()).toList());
            assertEquals(List.of(1L, 2L, 1L), customer.stream().map(item -> item.value).toList());
        }
    }

    @Test
    void streamTableJoinUsesLatestLookupAndDoesNotRetroactivelyChangePastOutput() {
        try (var driver = driver()) {
            var orders = input(driver, EventTimeLab.ORDERS);
            var customers = input(driver, EventTimeLab.CUSTOMERS);
            var output = driver.createOutputTopic(EventTimeLab.ENRICHED, new StringDeserializer(), new StringDeserializer());
            orders.pipeInput("a", "before", 1_000L);
            customers.pipeInput("a", "gold", 2_000L);
            orders.pipeInput("a", "during", 3_000L);
            customers.pipeInput("a", (String) null, 4_000L);
            orders.pipeInput("a", "after", 5_000L);
            assertEquals(List.of("before:unknown", "during:gold", "after:unknown"), output.readValuesToList());
        }
    }

    @Test
    void streamStreamJoinRequiresBothMatchingKeyAndTimestampRange() {
        try (var driver = driver()) {
            var orders = input(driver, EventTimeLab.ORDERS);
            var payments = input(driver, EventTimeLab.PAYMENTS);
            var output = driver.createOutputTopic(EventTimeLab.MATCHED, new StringDeserializer(), new StringDeserializer());
            orders.pipeInput("a", "order-a", 10_000L);
            payments.pipeInput("other", "other-key", 11_000L);
            payments.pipeInput("a", "too-late-for-order", 16_000L);
            assertTrue(output.isEmpty());
            payments.pipeInput("a", "exact-boundary", 15_000L);
            assertEquals(List.of("order-a:exact-boundary"), output.readValuesToList());
        }
    }

    @Test
    void tableTableJoinUpdatesWhenEitherTableChanges() {
        try (var driver = driver()) {
            var customers = input(driver, EventTimeLab.CUSTOMERS);
            var tiers = input(driver, EventTimeLab.TIERS);
            var output = driver.createOutputTopic(EventTimeLab.TABLE_JOIN, new StringDeserializer(), new StringDeserializer());
            customers.pipeInput("a", "Alice", 1_000L);
            assertTrue(output.isEmpty());
            tiers.pipeInput("a", "silver", 2_000L);
            customers.pipeInput("a", "Alicia", 3_000L);
            tiers.pipeInput("a", (String) null, 4_000L);
            assertEquals("Alice:silver", output.readValue());
            assertEquals("Alicia:silver", output.readValue());
            assertEquals(null, output.readValue());
            assertTrue(output.isEmpty());
        }
    }

    @Test
    void globalTableJoinLooksUpByValueWhilePreservingTheOrderKey() {
        try (var driver = driver()) {
            var catalog = input(driver, EventTimeLab.CATALOG);
            var orders = input(driver, EventTimeLab.ORDERS);
            var output = driver.createOutputTopic(EventTimeLab.GLOBAL_JOIN, new StringDeserializer(), new StringDeserializer());
            catalog.pipeInput("sku-7", "headphones", 1_000L);
            orders.pipeInput("order-91", "sku-7", 2_000L);
            var joined = output.readKeyValue();
            assertEquals("order-91", joined.key);
            assertEquals("sku-7:headphones", joined.value);
        }
    }

    private static org.apache.kafka.streams.TestInputTopic<String, String> input(TopologyTestDriver driver, String name) {
        return driver.createInputTopic(name, new StringSerializer(), new StringSerializer());
    }

    private static TopologyTestDriver driver() {
        var config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "event-time-test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        return new TopologyTestDriver(EventTimeLab.topology(), config);
    }
}
