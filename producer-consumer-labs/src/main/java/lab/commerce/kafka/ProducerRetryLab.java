package lab.commerce.kafka;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

final class ProducerRetryLab {
    private static final String BOOTSTRAP = "127.0.0.1:19096";

    static void run() throws Exception {
        try (var relay = new AckRelay();
             var admin = Admin.create(Map.of("bootstrap.servers", BOOTSTRAP,
                     "request.timeout.ms", 5000, "default.api.timeout.ms", 10000))) {
            verify(admin, relay, false);
            verify(admin, relay, true);
            long shortBackoff = verifyTimeoutBudget(admin, relay, 50);
            long longBackoff = verifyTimeoutBudget(admin, relay, 350);
            if (longBackoff - shortBackoff < 150) {
                throw new IllegalStateException("Longer backoff did not increase the first retry gap");
            }
        }
    }

    private static void verify(Admin admin, AckRelay relay, boolean idempotent) throws Exception {
        String topic = "lab.producer.retry." + UUID.randomUUID();
        var partition = new TopicPartition(topic, 0);
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)
                .configs(Map.of("retention.ms", "3600000")))).all().get(10, TimeUnit.SECONDS);

        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", BOOTSTRAP, "acks", "all",
                "enable.idempotence", idempotent, "max.in.flight.requests.per.connection", 1,
                "retries", 5, "request.timeout.ms", 10000, "delivery.timeout.ms", 30000),
                new StringSerializer(), new StringSerializer())) {
            var fault = relay.arm();
            var send = producer.send(new ProducerRecord<>(topic, 0, "order", "same-send"));
            try {
                fault.responseArrived.get(8, TimeUnit.SECONDS);
                long beforeRetry = admin.listOffsets(Map.of(partition, OffsetSpec.latest())).all()
                        .get(8, TimeUnit.SECONDS).get(partition).offset();
                if (beforeRetry != 1 || send.isDone()) {
                    throw new IllegalStateException("Expected one appended record with ACK still withheld");
                }
            } finally {
                fault.disconnect.complete(null);
            }

            long ackOffset = send.get(15, TimeUnit.SECONDS).offset();
            double retries = producer.metrics().entrySet().stream()
                    .filter(entry -> entry.getKey().group().equals("producer-metrics")
                            && entry.getKey().name().equals("record-retry-total"))
                    .mapToDouble(entry -> ((Number) entry.getValue().metricValue()).doubleValue())
                    .findFirst().orElseThrow();
            var expected = idempotent ? List.of("0:same-send") : List.of("0:same-send", "1:same-send");
            var seen = readBack(partition, expected.size());
            if (retries < 1 || ackOffset != expected.size() - 1 || !seen.equals(expected)) {
                throw new IllegalStateException("Unexpected retry outcome: retries=" + retries + " ACK=" + ackOffset
                        + " log=" + seen);
            }
            if (idempotent) {
                long nextOffset = producer.send(new ProducerRecord<>(topic, 0, "order", "next-send"))
                        .get(10, TimeUnit.SECONDS).offset();
                if (nextOffset != 1 || !readBack(partition, 2).equals(List.of("0:same-send", "1:next-send"))) {
                    throw new IllegalStateException("The next distinct send must append once at offset 1");
                }
            }
            System.out.printf("topic=%s; idempotence=%s; before retry end=1; retries=%.0f; ACK offset=%d; log=%s%n",
                    topic, idempotent, retries, ackOffset, seen);
        }
    }

    private static long verifyTimeoutBudget(Admin admin, AckRelay relay, int backoffMs) throws Exception {
        String topic = "lab.producer.timeout." + UUID.randomUUID();
        var partition = new TopicPartition(topic, 0);
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
        try (var producer = new KafkaProducer<>(Map.ofEntries(
                Map.entry("bootstrap.servers", BOOTSTRAP), Map.entry("acks", "all"),
                Map.entry("enable.idempotence", true), Map.entry("max.in.flight.requests.per.connection", 1),
                Map.entry("retries", 10), Map.entry("request.timeout.ms", 1100), Map.entry("delivery.timeout.ms", 4200),
                Map.entry("retry.backoff.ms", backoffMs), Map.entry("retry.backoff.max.ms", backoffMs),
                Map.entry("linger.ms", 0)), new StringSerializer(), new StringSerializer())) {
            producer.partitionsFor(topic);
            var attempts = new ConcurrentLinkedQueue<Long>();
            var callback = new CompletableFuture<Exception>();
            relay.timedAttempts.set(attempts);
            long elapsed;
            try {
                long start = System.nanoTime();
                var send = producer.send(new ProducerRecord<>(topic, 0, "order", "timed-out"),
                        (metadata, error) -> callback.complete(error));
                try {
                    send.get(8, TimeUnit.SECONDS);
                    throw new IllegalStateException("Withheld response unexpectedly yielded a successful send");
                } catch (ExecutionException failure) {
                    elapsed = Duration.ofNanos(System.nanoTime() - start).toMillis();
                    if (!(failure.getCause() instanceof TimeoutException)
                            || callback.get(2, TimeUnit.SECONDS) != failure.getCause()) {
                        throw failure;
                    }
                }
            } finally {
                relay.timedAttempts.set(null);
            }
            var times = List.copyOf(attempts);
            if (times.size() < 2 || times.size() >= 11 || elapsed < 3900 || elapsed > 6500) {
                throw new IllegalStateException("Unexpected delivery budget: attempts=" + times.size() + ", ms=" + elapsed);
            }
            long firstGap = Duration.ofNanos(times.get(1) - times.getFirst()).toMillis();
            if (firstGap < 1100 + backoffMs - 100 || !readBack(partition, 1).equals(List.of("0:timed-out"))) {
                throw new IllegalStateException("Unexpected request timeout/backoff or log: gap=" + firstGap);
            }
            System.out.printf("Timeout budget: backoff=%d ms, attempts=%d, first request gap=%d ms, callback=%d ms, one record in log%n",
                    backoffMs, times.size(), firstGap, elapsed);
            return firstGap;
        }
    }

    private static List<String> readBack(TopicPartition partition, int expected) {
        try (var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", BOOTSTRAP, "enable.auto.commit", false),
                new StringDeserializer(), new StringDeserializer())) {
            consumer.assign(List.of(partition));
            consumer.seek(partition, 0);
            var seen = new ArrayList<String>();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (seen.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(250)).forEach(record -> seen.add(record.offset() + ":" + record.value()));
            }
            if (consumer.endOffsets(List.of(partition), Duration.ofSeconds(5)).get(partition) != expected) {
                throw new IllegalStateException("Log end did not match expected count");
            }
            return seen;
        }
    }

    private static final class Fault {
        final CompletableFuture<Void> responseArrived = new CompletableFuture<>();
        final CompletableFuture<Void> disconnect = new CompletableFuture<>();
    }

    // Local fixture only: relay Kafka frames unchanged except for one Produce response.
    private static final class AckRelay implements AutoCloseable {
        private final ServerSocket listener = new ServerSocket(19096, 16, InetAddress.getLoopbackAddress());
        private final java.util.concurrent.ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
        private final java.util.Set<Socket> sockets = ConcurrentHashMap.newKeySet();
        private final AtomicReference<Fault> pending = new AtomicReference<>();
        private final AtomicReference<ConcurrentLinkedQueue<Long>> timedAttempts = new AtomicReference<>();

        AckRelay() throws IOException {
            workers.submit(() -> {
                while (!listener.isClosed()) {
                    Socket client = listener.accept();
                    sockets.add(client);
                    workers.submit(() -> connect(client));
                }
                return null;
            });
        }

        Fault arm() {
            var fault = new Fault();
            if (!pending.compareAndSet(null, fault)) {
                throw new IllegalStateException("A response drop is already armed");
            }
            return fault;
        }

        private void connect(Socket client) {
            var produceRequests = ConcurrentHashMap.<Integer>newKeySet();
            try (client; var broker = new Socket("127.0.0.1", 19097)) {
                sockets.add(broker);
                try {
                    workers.submit(() -> forwardRequests(client, broker, produceRequests));
                    var responses = new DataInputStream(broker.getInputStream());
                    var output = new DataOutputStream(client.getOutputStream());
                    while (true) {
                        byte[] frame = readFrame(responses);
                        int correlation = ByteBuffer.wrap(frame).getInt();
                        if (produceRequests.remove(correlation)) {
                            if (timedAttempts.get() != null) {
                                continue;
                            }
                            var fault = pending.getAndSet(null);
                            if (fault != null) {
                                fault.responseArrived.complete(null);
                                fault.disconnect.get(9, TimeUnit.SECONDS);
                                return;
                            }
                        }
                        writeFrame(output, frame);
                    }
                } finally {
                    sockets.remove(broker);
                }
            } catch (Exception ignored) {
                // Disconnects close this connection. The lab verifies ACKs, retries and readback.
            } finally {
                sockets.remove(client);
            }
        }

        private void forwardRequests(Socket client, Socket broker, java.util.Set<Integer> produceRequests) {
            try {
                var input = new DataInputStream(client.getInputStream());
                var output = new DataOutputStream(broker.getOutputStream());
                while (true) {
                    byte[] frame = readFrame(input);
                    ByteBuffer header = ByteBuffer.wrap(frame);
                    if (header.getShort(0) == ApiKeys.PRODUCE.id) {
                        produceRequests.add(header.getInt(4));
                        var attempts = timedAttempts.get();
                        if (attempts != null) {
                            attempts.add(System.nanoTime());
                        }
                    }
                    writeFrame(output, frame);
                }
            } catch (IOException ignored) {
                try { broker.close(); } catch (IOException closeIgnored) { }
            }
        }

        private static byte[] readFrame(DataInputStream input) throws IOException {
            int size = input.readInt();
            if (size < 4 || size > 16 * 1024 * 1024) {
                throw new IOException("Invalid Kafka frame length: " + size);
            }
            byte[] frame = input.readNBytes(size);
            if (frame.length != size) {
                throw new EOFException();
            }
            return frame;
        }

        private static void writeFrame(DataOutputStream output, byte[] frame) throws IOException {
            output.writeInt(frame.length);
            output.write(frame);
            output.flush();
        }

        @Override
        public void close() throws IOException {
            listener.close();
            for (Socket socket : sockets) {
                socket.close();
            }
            workers.shutdownNow();
        }
    }
}
