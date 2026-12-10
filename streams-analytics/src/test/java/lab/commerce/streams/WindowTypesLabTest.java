package lab.commerce.streams;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.WindowedSerdes;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WindowTypesLabTest {
    @Test
    void hoppingWindowUsesPayloadTimeAndPlacesOneEventInTwoWindows() {
        try (var driver = driver()) {
            var input = driver.createInputTopic(WindowTypesLab.INPUT, new StringSerializer(), new StringSerializer());
            var output = driver.createOutputTopic(WindowTypesLab.HOPPING,
                    WindowedSerdes.timeWindowedSerdeFrom(String.class, 10_000L).deserializer(), new LongDeserializer());
            input.pipeInput("a", "7000", 70_000L);
            var windows = output.readKeyValuesToList();
            assertEquals(List.of(0L, 5_000L), windows.stream().map(row -> row.key.window().start()).sorted().toList());
            assertEquals(List.of(1L, 1L), windows.stream().map(row -> row.value).toList());
        }
    }

    @Test
    void slidingJoinsTheCountOnlyWithinItsTimeDifference() {
        try (var driver = driver()) {
            var input = driver.createInputTopic(WindowTypesLab.INPUT, new StringSerializer(), new StringSerializer());
            var output = driver.createOutputTopic(WindowTypesLab.SLIDING,
                    WindowedSerdes.timeWindowedSerdeFrom(String.class, 5_000L).deserializer(), new LongDeserializer());
            input.pipeInput("a", "10000", 100_000L);
            input.pipeInput("a", "13000", 100_100L);
            assertTrue(output.readValuesToList().contains(2L));
            input.pipeInput("a", "21000", 100_200L);
            var afterGap = output.readValuesToList();
            assertFalse(afterGap.isEmpty());
            assertTrue(afterGap.stream().allMatch(count -> count == 1L));
        }
    }

    @Test
    void lateBridgeMergesSessions() {
        try (var driver = driver()) {
            var input = driver.createInputTopic(WindowTypesLab.INPUT, new StringSerializer(), new StringSerializer());
            input.pipeInput("a", "1000", 100_000L);
            input.pipeInput("a", "9000", 100_100L);
            var sessions = driver.<String, Long>getSessionStore(WindowTypesLab.SESSION_STORE);
            try (var before = sessions.fetch("a")) {
                assertEquals(1L, before.next().value);
                assertEquals(1L, before.next().value);
                assertFalse(before.hasNext());
            }
            input.pipeInput("a", "5000", 100_200L);
            try (var after = sessions.fetch("a")) {
                var merged = after.next();
                assertEquals(3L, merged.value);
                assertEquals(1_000L, merged.key.window().start());
                assertEquals(9_000L, merged.key.window().end());
                assertFalse(after.hasNext());
            }
        }
    }

    @Test
    void suppressionWaitsForStreamTimeAndIgnoresProcessingClock() {
        try (var driver = driver()) {
            var input = driver.createInputTopic(WindowTypesLab.INPUT, new StringSerializer(), new StringSerializer());
            var output = driver.createOutputTopic(WindowTypesLab.FINAL,
                    WindowedSerdes.timeWindowedSerdeFrom(String.class, 10_000L).deserializer(), new LongDeserializer());
            input.pipeInput("a", "1000", 100_000L);
            input.pipeInput("a", "3000", 100_100L);
            driver.advanceWallClockTime(Duration.ofMinutes(1));
            assertTrue(output.isEmpty());
            input.pipeInput("clock", "11000", 100_200L);
            assertTrue(output.isEmpty());
            input.pipeInput("clock", "13000", 100_300L);
            var emitted = output.readKeyValue();
            assertEquals("a", emitted.key.key());
            assertEquals(2L, emitted.value);
            assertTrue(output.isEmpty());
        }
    }

    private static TopologyTestDriver driver() {
        var config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "window-types-test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        return new TopologyTestDriver(WindowTypesLab.topology(), config);
    }
}
