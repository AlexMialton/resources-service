package by.javaguru.resources.kafka.config;

import by.javaguru.resources.kafka.properties.TopicProperties;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.AfterRollbackProcessor;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultAfterRollbackProcessor;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    public static final int BACKOFF_INTERVAL = 500;
    public static final int BACKOFF_ATTEMPTS = 5;

    public static final String DLT_SUFFIX = "-dlt";

    // PRODUCER CONFIGURATION

    @Bean
    ProducerFactory<String, Object> producerFactory(KafkaProperties kafkaProperties, MeterRegistry meterRegistry) {

        var producerProperties = kafkaProperties.buildProducerProperties();

        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);

        var producerFactory = new DefaultKafkaProducerFactory<String, Object>(producerProperties);
        producerFactory.addListener(new MicrometerProducerListener<>(meterRegistry));
        assert kafkaProperties.getProducer().getTransactionIdPrefix() != null;
        producerFactory.setTransactionIdPrefix(kafkaProperties.getProducer().getTransactionIdPrefix());

        return producerFactory;
    }

    @Bean
    KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        var kafkaTemplate = new KafkaTemplate<>(producerFactory);
        kafkaTemplate.setObservationEnabled(true); // Enable producer monitoring

        return kafkaTemplate;
    }

    @Bean
    NewTopic educationTopic(TopicProperties topicProperties) {
        var serviceProperties = topicProperties.outbound().get("education-topic");
        return TopicBuilder.name(serviceProperties.name())
                .partitions(serviceProperties.partitions())
                .replicas(serviceProperties.replicas())
                .configs(Map.of(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, serviceProperties.minInSyncReplicas()))
                .build();
    }

    @Bean
    NewTopic vacationTopic(TopicProperties topicProperties) {
        var serviceProperties = topicProperties.outbound().get("vacation-topic");
        return TopicBuilder.name(serviceProperties.name())
                .partitions(serviceProperties.partitions())
                .replicas(serviceProperties.replicas())
                .configs(Map.of(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, serviceProperties.minInSyncReplicas()))
                .build();
    }

    @Bean
    NewTopic vacationDltTopic(TopicProperties topicProperties) {
        var serviceProperties = topicProperties.outbound().get("vacation-topic");
        return TopicBuilder.name(serviceProperties.name() + DLT_SUFFIX)
                .partitions(serviceProperties.partitions())
                .replicas(serviceProperties.replicas())
                .configs(Map.of(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, serviceProperties.minInSyncReplicas()))
                .build();
    }

    @Bean
    NewTopic businessTripTopic(TopicProperties topicProperties) {
        var serviceProperties = topicProperties.outbound().get("business-trip-topic");
        return TopicBuilder.name(serviceProperties.name())
                .partitions(serviceProperties.partitions())
                .replicas(serviceProperties.replicas())
                .configs(Map.of(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, serviceProperties.minInSyncReplicas()))
                .build();
    }

    // CONSUMER CONFIGURATION

    @Bean
    ConsumerFactory<String, Object> consumerFactory(KafkaProperties kafkaProperties) {

        var consumerProperties = kafkaProperties.buildConsumerProperties();

        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        consumerProperties.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JacksonJsonDeserializer.class);

        return new DefaultKafkaConsumerFactory<>(consumerProperties);
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            AfterRollbackProcessor<String, Object> afterRollbackProcessor,
            KafkaTransactionManager<?, ?> kafkaTransactionManager) {

        var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        factory.setConsumerFactory(consumerFactory);
        factory.setAfterRollbackProcessor(afterRollbackProcessor);
        factory.getContainerProperties().setObservationEnabled(true);

        factory.getContainerProperties().setKafkaAwareTransactionManager(kafkaTransactionManager);

        return factory;
    }

    @Bean
    KafkaTransactionManager<String, Object> kafkaTransactionManager(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTransactionManager<>(producerFactory);
    }

    @Bean
    AfterRollbackProcessor<String, Object> afterRollbackProcessor(KafkaTemplate<String, Object> kafkaTemplate) {
        return new DefaultAfterRollbackProcessor<>(
                new DeadLetterPublishingRecoverer(kafkaTemplate),
                new FixedBackOff(BACKOFF_INTERVAL, BACKOFF_ATTEMPTS),
                kafkaTemplate,
                true);
    }

    @Bean
    NewTopic resourcesDltTopic(TopicProperties topicProperties) {
        var serviceProperties = topicProperties.inbound().get("inbox-topic");
        return TopicBuilder.name(serviceProperties.name() + DLT_SUFFIX)
                .partitions(serviceProperties.partitions())
                .replicas(serviceProperties.replicas())
                .configs(Map.of(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, serviceProperties.minInSyncReplicas()))
                .build();
    }
}
