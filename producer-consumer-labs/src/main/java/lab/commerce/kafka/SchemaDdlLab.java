package lab.commerce.kafka;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import lab.commerce.kafka.avro.LabOrder;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public final class SchemaDdlLab {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String V1 = """
            {"type":"record","name":"LabOrder","namespace":"lab.commerce.kafka.avro","fields":[{"name":"id","type":"string"}]}
            """;
    private static final String BAD = """
            {"type":"record","name":"LabOrder","namespace":"lab.commerce.kafka.avro","fields":[{"name":"id","type":"string"},
            {"name":"source","type":"string"},{"name":"region","type":"string"}]}
            """;

    static void run(Path events, String topic) throws Exception {
        var lines = Files.readAllLines(events);
        require(lines.size() == 2, "Expected two CDC envelopes");
        JsonNode oldEnvelope = JSON.readTree(lines.get(0));
        JsonNode newEnvelope = JSON.readTree(lines.get(1));
        require(oldEnvelope.path("op").asText().equals("r") && newEnvelope.path("op").asText().equals("c"),
                "Expected snapshot then streaming insert");
        JsonNode oldRow = oldEnvelope.required("after");
        JsonNode newRow = newEnvelope.required("after");
        require(!oldRow.has("source") && newRow.required("source").asText().equals("mobile"),
                "Expected CDC schema change from absent source to mobile");

        String registry = "http://127.0.0.1:" + System.getenv().getOrDefault("REGISTRY_PORT", "18081");
        String subject = "lab-ddl-" + UUID.randomUUID() + "-value";
        String versions = registry + "/subjects/" + subject + "/versions";
        try (var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
            request(client, "PUT", registry + "/config/" + subject, "{\"compatibility\":\"FULL\"}", 200);
            Schema v2 = LabOrder.getClassSchema();
            int id1 = register(client, versions, V1, 200);
            int id2 = register(client, versions, v2.toString(), 200);
            register(client, versions, BAD, 409);
            require(id1 != id2, "Expected distinct schema IDs");
            Schema v1 = new Schema.Parser().parse(V1);
            var oldPayload = encode(id1, v1, oldRow, false);
            var newPayload = encode(id2, v2, newRow, true);
            var replayed = replayAvro(topic, oldPayload, newPayload);
            oldPayload = replayed.get(0);
            newPayload = replayed.get(1);
            var oldWithNew = decode(client, registry, oldPayload, v2);
            var newWithOld = decode(client, registry, newPayload, v1);
            var newWithNew = decode(client, registry, newPayload, v2);
            require(oldWithNew.get("id").toString().equals(oldRow.required("id").asText())
                    && oldWithNew.get("source").toString().equals("web"), "V2 default did not resolve V1 bytes");
            require(newWithOld.get("id").toString().equals(newRow.required("id").asText()), "V1 failed to read V2 bytes");
            require(newWithNew.get("source").toString().equals("mobile"), "V2 did not preserve the new value");
            var oldSpecific = decodeSpecific(client, registry, oldPayload, v2);
            var newSpecific = decodeSpecific(client, registry, newPayload, v2);
            require(oldSpecific.getSource().toString().equals("web")
                    && newSpecific.getSource().toString().equals("mobile"), "Generated SpecificRecord failed schema evolution");
            verifyReaderHandoff(client, registry, topic, v1, oldPayload, newPayload);
            verifyReaderOverlap(client, registry, topic + "-overlap", v1, oldPayload, newPayload);
            System.out.printf("CDC V1/V2 schema IDs %d/%d; V2 read V1 with web, V1 read V2, incompatible schema rejected; generated SpecificRecord read both versions%n", id1, id2);
        }
    }

    private static void verifyReaderHandoff(HttpClient client, String registry, String topic, Schema v1,
                                            byte[] oldPayload, byte[] newPayload) throws Exception {
        String brokers = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS",
                "localhost:" + System.getenv().getOrDefault("KAFKA_PORT", "19092"));
        var partition = new TopicPartition(topic, 0);
        var options = Map.<String, Object>of("bootstrap.servers", brokers, "group.id", topic + ".upgrade",
                "enable.auto.commit", false, "auto.offset.reset", "earliest", "max.poll.records", 1);
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", brokers),
                new StringSerializer(), new ByteArraySerializer())) {
            for (byte[] bytes : List.of(oldPayload, newPayload)) {
                producer.send(new ProducerRecord<>(topic, 0, null, bytes)).get(10, TimeUnit.SECONDS);
            }
        }

        long checkpoint;
        try (var oldReader = new KafkaConsumer<>(options, new StringDeserializer(), new ByteArrayDeserializer())) {
            oldReader.subscribe(List.of(topic));
            var oldRecord = nextRecord(oldReader);
            var newRecord = nextRecord(oldReader);
            require(oldRecord.offset() + 1 == newRecord.offset()
                            && decode(client, registry, oldRecord.value(), v1).get("id") != null
                            && decode(client, registry, newRecord.value(), v1).get("id") != null,
                    "V1 reader could not process both writer versions");
            checkpoint = newRecord.offset() + 1;
            oldReader.commitSync(Map.of(partition, new org.apache.kafka.clients.consumer.OffsetAndMetadata(checkpoint)),
                    Duration.ofSeconds(10));
        }
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        var child = new ProcessBuilder(java, "-cp", processClasspath(), SchemaDdlLab.class.getName(),
                brokers, registry, topic, Long.toString(checkpoint)).inheritIO().start();
        try {
            require(child.waitFor(45, TimeUnit.SECONDS), "V2 JVM did not finish");
            require(child.exitValue() == 0, "V2 JVM failed to resume the group");
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
            }
        }
        try (var admin = org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers", brokers))) {
            var offsets = admin.listConsumerGroupOffsets(topic + ".upgrade").partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS);
            require(offsets.containsKey(partition) && offsets.get(partition).offset() == checkpoint + 2,
                    "Broker did not persist the new JVM's checkpoint");
        }
        System.out.printf("Schema reader handoff: V1 committed %d, V2 JVM %d resumed at %d and committed %d%n",
                checkpoint, child.pid(), checkpoint, checkpoint + 2);
    }

    private static String processClasspath() throws Exception {
        if (SchemaDdlLab.class.getClassLoader() instanceof java.net.URLClassLoader loader) {
            var paths = new ArrayList<String>();
            for (var url : loader.getURLs()) {
                paths.add(Path.of(url.toURI()).toString());
            }
            return String.join(java.io.File.pathSeparator, paths);
        }
        return System.getProperty("java.class.path");
    }

    public static void main(String[] args) throws Exception {
        String brokers = args[0];
        String registry = args[1];
        String topic = args[2];
        boolean overlap = "overlap".equals(args[3]);
        long checkpoint = overlap ? 0 : Long.parseLong(args[3]);
        var options = Map.<String, Object>of("bootstrap.servers", brokers, "group.id", topic + ".upgrade",
                "enable.auto.commit", false, "auto.offset.reset", overlap ? "earliest" : "none", "max.poll.records", 1);
        Schema v2 = LabOrder.getClassSchema();
        try (var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
             var newReader = new KafkaConsumer<>(options, new StringDeserializer(), new ByteArrayDeserializer())) {
            newReader.subscribe(List.of(topic));
            var oldRecord = nextRecord(newReader);
            var newRecord = nextRecord(newReader);
            require(oldRecord.offset() == checkpoint && newRecord.offset() == checkpoint + 1
                            && "web".contentEquals(decodeSpecific(client, registry, oldRecord.value(), v2).getSource())
                            && "mobile".contentEquals(decodeSpecific(client, registry, newRecord.value(), v2).getSource()),
                    "V2 reader did not take over the checkpoint and decode both versions");
            var partition = new TopicPartition(topic, oldRecord.partition());
            require(newRecord.partition() == partition.partition(), "Expected both writer versions on one partition");
            newReader.commitSync(Map.of(partition, new org.apache.kafka.clients.consumer.OffsetAndMetadata(checkpoint + 2)),
                    Duration.ofSeconds(10));
            if (overlap) {
                var continued = nextRecord(newReader);
                require(continued.partition() != partition.partition() && continued.offset() == 2
                                && "mobile".contentEquals(decodeSpecific(client, registry, continued.value(), v2).getSource()),
                        "V2 did not take over V1 partition at the committed offset");
                newReader.commitSync(Duration.ofSeconds(10));
            }
        }
    }

    private static void verifyReaderOverlap(HttpClient client, String registry, String topic, Schema v1,
                                            byte[] oldPayload, byte[] newPayload) throws Exception {
        String brokers = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS",
                "localhost:" + System.getenv().getOrDefault("KAFKA_PORT", "19092"));
        String group = topic + ".upgrade";
        var options = Map.<String, Object>of("bootstrap.servers", brokers, "group.id", group,
                "enable.auto.commit", false, "auto.offset.reset", "earliest", "max.poll.records", 1);
        try (var admin = org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers", brokers));
             var producer = new KafkaProducer<>(Map.of("bootstrap.servers", brokers),
                     new StringSerializer(), new ByteArraySerializer())) {
            admin.createTopics(List.of(new org.apache.kafka.clients.admin.NewTopic(topic, 2, (short) 1)
                    .configs(Map.of("retention.ms", "3600000")))).all().get(10, TimeUnit.SECONDS);
            var child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", processClasspath(), SchemaDdlLab.class.getName(),
                    brokers, registry, topic, "overlap").inheritIO().start();
            try {
                TopicPartition oldPartition;
                try (var oldReader = new KafkaConsumer<>(options, new StringDeserializer(), new ByteArrayDeserializer())) {
                    oldReader.subscribe(List.of(topic));
                    long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
                    while (oldReader.assignment().size() != 1 && child.isAlive() && System.nanoTime() < deadline) {
                        oldReader.poll(Duration.ofMillis(100));
                    }
                    require(oldReader.assignment().size() == 1, "Readers did not overlap with one partition each");
                    oldPartition = oldReader.assignment().iterator().next();
                    for (int partition = 0; partition < 2; partition++) {
                        for (byte[] bytes : List.of(oldPayload, newPayload)) {
                            producer.send(new ProducerRecord<>(topic, partition, null, bytes)).get(10, TimeUnit.SECONDS);
                        }
                    }
                    for (byte[] expected : List.of(oldPayload, newPayload)) {
                        var record = nextRecord(oldReader);
                        require(java.util.Arrays.equals(record.value(), expected)
                                        && decode(client, registry, record.value(), v1).get("id") != null,
                                "V1 could not decode a writer version");
                    }
                    oldReader.commitSync(Duration.ofSeconds(10));
                    var peerPartition = new TopicPartition(topic, 1 - oldPartition.partition());
                    deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
                    boolean peerCommitted = false;
                    while (child.isAlive() && System.nanoTime() < deadline) {
                        var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                                .get(5, TimeUnit.SECONDS);
                        if (offsets.containsKey(peerPartition) && offsets.get(peerPartition).offset() == 2) {
                            peerCommitted = true;
                            break;
                        }
                        Thread.sleep(200);
                    }
                    require(peerCommitted, "V2 did not commit its partition while V1 was still running");
                }
                producer.send(new ProducerRecord<>(topic, oldPartition.partition(), null, newPayload))
                        .get(10, TimeUnit.SECONDS);
                require(child.waitFor(30, TimeUnit.SECONDS) && child.exitValue() == 0,
                        "V2 JVM did not finish the overlapping upgrade");
                var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                        .get(10, TimeUnit.SECONDS);
                require(offsets.get(oldPartition).offset() == 3, "V2 takeover offset was not committed");
                System.out.printf("Overlapping V1/V2 JVMs decoded both versions; V2 took partition %d at offset 2%n",
                        oldPartition.partition());
            } finally {
                if (child.isAlive()) {
                    child.destroyForcibly();
                }
            }
        }
    }

    private static org.apache.kafka.clients.consumer.ConsumerRecord<String, byte[]> nextRecord(
            KafkaConsumer<String, byte[]> consumer) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            var records = consumer.poll(Duration.ofMillis(250));
            if (!records.isEmpty()) {
                return records.iterator().next();
            }
        }
        throw new IllegalStateException("Timed out waiting for schema rollout record");
    }

    private static List<byte[]> replayAvro(String topic, byte[] oldPayload, byte[] newPayload) throws Exception {
        String port = System.getenv().getOrDefault("KAFKA_PORT", "19092");
        String brokers = System.getenv().getOrDefault("LAB_BOOTSTRAP_SERVERS", "localhost:" + port);
        var partition = new TopicPartition(topic, 0);
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", brokers),
                new StringSerializer(),
                new ByteArraySerializer());
             var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", brokers,
                     "enable.auto.commit", false, "auto.offset.reset", "earliest"),
                     new StringDeserializer(),
                     new ByteArrayDeserializer())) {
            for (byte[] bytes : List.of(oldPayload, newPayload)) {
                producer.send(new ProducerRecord<>(topic, 0, null, bytes))
                        .get(10, TimeUnit.SECONDS);
            }
            consumer.assign(List.of(partition));
            var replayed = new ArrayList<byte[]>();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (replayed.size() < 2 && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(250)).forEach(record -> replayed.add(record.value()));
            }
            require(replayed.size() == 2, "Expected both Avro records from Kafka");
            return replayed;
        }
    }

    private static byte[] encode(int id, Schema schema, JsonNode row, boolean withSource) throws Exception {
        var record = new GenericData.Record(schema);
        record.put("id", row.required("id").asText());
        if (withSource) {
            record.put("source", row.required("source").asText());
        }
        var bytes = new ByteArrayOutputStream();
        bytes.write(ByteBuffer.allocate(5).put((byte) 0).putInt(id).array());
        var encoder = EncoderFactory.get().directBinaryEncoder(bytes, null);
        new GenericDatumWriter<GenericRecord>(schema).write(record, encoder);
        encoder.flush();
        return bytes.toByteArray();
    }

    private static LabOrder decodeSpecific(HttpClient client, String registry, byte[] bytes, Schema reader) throws Exception {
        var writer = writerSchema(client, registry, bytes);
        var decoder = DecoderFactory.get().binaryDecoder(bytes, 5, bytes.length - 5, null);
        return new SpecificDatumReader<LabOrder>(writer, reader).read(null, decoder);
    }

    private static GenericRecord decode(HttpClient client, String registry, byte[] bytes, Schema reader) throws Exception {
        var writer = writerSchema(client, registry, bytes);
        var decoder = DecoderFactory.get().binaryDecoder(bytes, 5, bytes.length - 5, null);
        return new GenericDatumReader<GenericRecord>(writer, reader).read(null, decoder);
    }

    private static Schema writerSchema(HttpClient client, String registry, byte[] bytes) throws Exception {
        var buffer = ByteBuffer.wrap(bytes);
        require(buffer.get() == 0, "Unexpected framing version");
        int id = buffer.getInt();
        var response = request(client, "GET", registry + "/schemas/ids/" + id, null, 200);
        return new Schema.Parser().parse(JSON.readTree(response).required("schema").asText());
    }

    private static int register(HttpClient client, String uri, String schema, int status) throws Exception {
        String body = JSON.writeValueAsString(Map.of("schema", schema));
        var response = request(client, "POST", uri, body, status);
        return status == 200 ? JSON.readTree(response).required("id").asInt() : -1;
    }

    private static String request(HttpClient client, String method, String uri, String body, int status) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create(uri)).timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json");
        var request = builder.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body)).build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofString());
        require(response.statusCode() == status, "Registry HTTP " + response.statusCode() + ": " + response.body());
        return response.body();
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
