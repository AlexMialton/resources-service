package by.javaguru.resources.kafka.producer;

import by.javaguru.jdmik17.common.resources.ResourcesCheckEvent;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class BaseProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final MeterRegistry meterRegistry;

    @Value("${app.kafka-topics.saga-topic.name}")
    private String topicName;

    public void sendResourcesCheckEvent(String messageId, ResourcesCheckEvent event) {

        log.info("Sending ResourcesCheckDecision event with data: {}", event);

        kafkaTemplate.send(topicName, messageId, event).whenComplete((result, ex) -> {
            if (ex == null) {
                log.info(
                        "ResourcesCheckDecision event sent to partition: {}",
                        result.getRecordMetadata().partition());
            } else {
                log.error("Failed to send a ResourcesCheckDecision event", ex);
                meterRegistry
                        .counter("Kafka_send_errors_total", "topic", topicName, "error_type", ex.getMessage())
                        .increment();
            }
        });
    }
}
