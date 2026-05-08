package by.javaguru.resources;

import by.javaguru.resources.kafka.properties.TopicProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(TopicProperties.class)
public class ResourcesServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(ResourcesServiceApplication.class, args);
    }
}
