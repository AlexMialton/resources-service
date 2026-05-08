package by.javaguru.resources.kafka.properties;

import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("app.kafka-topics")
public record TopicProperties(Map<String, TopicConfig> outbound, Map<String, TopicConfig> inbound) {
    public record TopicConfig(String name, Integer partitions, Integer replicas, String minInSyncReplicas) {}
}
