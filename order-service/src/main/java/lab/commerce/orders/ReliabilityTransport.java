package lab.commerce.orders;

import java.util.HashMap;
import java.util.Map;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration(proxyBeanMethods = false)
class ReliabilityTransport {
    static final String INPUT = "lab.reliability.input";
    static final String DLT = "lab.reliability.dlt";
    static final String REPLAYED = "lab-replayed";
    private final String brokers;
    private final DefaultKafkaProducerFactory<String, byte[]> producerFactory;
    private final KafkaTemplate<String, byte[]> publisher;

    ReliabilityTransport(@Value("${spring.kafka.bootstrap-servers}") String brokers) {
        this.brokers = brokers;
        producerFactory = new DefaultKafkaProducerFactory<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10000,
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000,
                ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000), new StringSerializer(), new ByteArraySerializer());
        publisher = new KafkaTemplate<>(producerFactory);
    }

    KafkaTemplate<String, byte[]> publisher() {
        return publisher;
    }

    Map<String, Object> consumerProperties() {
        return new HashMap<>(Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"));
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, byte[]> reliabilityFactory(
            @Value("${lab.reliability.dlt:lab.reliability.dlt}") String deadLetterTopic) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, byte[]>();
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(
                consumerProperties(), new StringDeserializer(), new ByteArrayDeserializer()));
        factory.getContainerProperties().setDeliveryAttemptHeader(true);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);

        // [CH07] Preserve raw bytes and Kafka failure headers. A failed DLT publish must fail recovery.
        var recoverer = new DeadLetterPublishingRecoverer(publisher,
                (record, exception) -> new TopicPartition(deadLetterTopic, record.partition()));
        recoverer.setFailIfSendResultIsError(true);
        var errors = new DefaultErrorHandler(recoverer, new FixedBackOff(250, 2));
        errors.addNotRetryableExceptions(ReliabilityLab.PoisonMessage.class);
        errors.setRetryListeners((record, error, attempt) ->
                LoggerFactory.getLogger(ReliabilityTransport.class).warn("Reliability lab key={}, attempt={}", record.key(), attempt));
        factory.setCommonErrorHandler(errors);
        return factory;
    }

    @PreDestroy
    void close() {
        producerFactory.destroy();
    }
}
