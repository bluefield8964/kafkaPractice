package lab.commerce.streams;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.state.Stores;

public final class OrderAnalytics {
    static final String ORDERS = "commerce.orders.events";
    static final String COUNTS = "commerce.analytics.order-deliveries";

    static Topology topology() {
        var builder = new StreamsBuilder();
        // [CH10.03] Count observed deliveries by order ID, including duplicate applications.
        // EOS protects Kafka read-process-write retries, not an upstream event published twice.
        builder.stream(ORDERS, Consumed.with(Serdes.String(), Serdes.String()))
                .filter((key, value) -> key != null && value != null)
                .groupByKey()
                .count(Materialized.<String, Long>as(Stores.inMemoryKeyValueStore("order-delivery-counts")).withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()))
                .toStream()
                .to(COUNTS, Produced.with(Serdes.String(), Serdes.Long()));
        return builder.build();
    }

    public static void main(String[] args) throws InterruptedException {
        var config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "commerce-order-deliveries-v1");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:19092"));
        config.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        config.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        var topology = topology();
        System.out.println(topology.describe());

        var streams = new KafkaStreams(topology, config);
        var closed = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(10));
            closed.countDown();
        }));
        streams.start();
        closed.await();
    }
}
