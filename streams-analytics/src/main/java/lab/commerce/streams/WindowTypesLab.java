package lab.commerce.streams;

import java.time.Duration;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.SessionWindows;
import org.apache.kafka.streams.kstream.SlidingWindows;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.WindowedSerdes;
import org.apache.kafka.streams.state.Stores;

final class WindowTypesLab {
    static final String INPUT = "lab.windows.events";
    static final String HOPPING = "lab.windows.hopping";
    static final String SLIDING = "lab.windows.sliding";
    static final String FINAL = "lab.windows.final";
    static final String SESSION_STORE = "lab-window-sessions";

    private WindowTypesLab() {}

    static Topology topology() {
        var builder = new StreamsBuilder();
        var text = Serdes.String();
        var longs = Serdes.Long();
        var ten = Duration.ofSeconds(10);
        var five = Duration.ofSeconds(5);
        var grace = Duration.ofSeconds(2);
        var grouped = builder.stream(INPUT, Consumed.with(text, text)
                        .withTimestampExtractor((record, partitionTime) -> Long.parseLong((String) record.value())))
                .groupByKey(Grouped.with(text, text));
        var tenSecondOutput = Produced.with(WindowedSerdes.timeWindowedSerdeFrom(String.class, ten.toMillis()), longs);

        grouped.windowedBy(TimeWindows.ofSizeAndGrace(ten, grace).advanceBy(five))
                .count(Materialized.as(Stores.inMemoryWindowStore("lab-window-hopping", ten.plus(grace), ten, false)))
                .toStream().to(HOPPING, tenSecondOutput);

        grouped.windowedBy(SlidingWindows.ofTimeDifferenceAndGrace(five, grace))
                .count(Materialized.as(Stores.inMemoryWindowStore("lab-window-sliding", five.plus(grace), five, false)))
                .toStream().to(SLIDING, Produced.with(
                        WindowedSerdes.timeWindowedSerdeFrom(String.class, five.toMillis()), longs));

        var sessionGrace = Duration.ofSeconds(20);
        grouped.windowedBy(SessionWindows.ofInactivityGapAndGrace(five, sessionGrace))
                .count(Materialized.as(Stores.inMemorySessionStore(SESSION_STORE, five.plus(sessionGrace))));

        grouped.windowedBy(TimeWindows.ofSizeAndGrace(ten, grace))
                .count(Materialized.as(Stores.inMemoryWindowStore("lab-window-final", ten.plus(grace), ten, false)))
                // The strict bound prevents early output when capacity is reached.
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.maxRecords(100).shutDownWhenFull()))
                .toStream().to(FINAL, tenSecondOutput);

        return builder.build();
    }
}
