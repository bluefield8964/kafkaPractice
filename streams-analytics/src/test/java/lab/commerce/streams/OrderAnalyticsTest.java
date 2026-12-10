package lab.commerce.streams;

import java.util.List;
import java.util.Properties;

import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class OrderAnalyticsTest {
    @Test
    void countsDeliveriesPerKeyAndIgnoresTombstones() {
        var config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "order-deliveries-test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        try (var driver = new TopologyTestDriver(OrderAnalytics.topology(), config)) {
            var input = driver.createInputTopic(OrderAnalytics.ORDERS, new StringSerializer(), new StringSerializer());
            var output = driver.createOutputTopic(OrderAnalytics.COUNTS, new StringDeserializer(), new LongDeserializer());
            input.pipeInput("A", "created");
            input.pipeInput("B", "created");
            input.pipeInput("A", "duplicate");
            input.pipeInput("A", (String) null);

            assertEquals(List.of(1L, 1L, 2L), output.readValuesToList());
        }
    }
}
