package by.javaguru.resources.kafka.handler;

import by.javaguru.jdmik17.common.resources.ResourcesCheckCommand;
import by.javaguru.resources.service.ResourcesService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Slf4j
@RequiredArgsConstructor
@Component
public class ResourcesCommandHandler {

    private final ResourcesService resourcesService;

    @KafkaListener(topics = "${app.kafka-topics.resources-topic}", groupId = "resources-group")
    public void handleResourcesCheckCommand(
            @Payload ResourcesCheckCommand command, @Header(KafkaHeaders.RECEIVED_KEY) String messageKey) {

        log.info("Received ResourcesCheckCommand with key: {}", messageKey);

        resourcesService.checkAvailability(command, messageKey);
        log.info("Processed ResourcesCheckCommand with key: {}", messageKey);
    }
}
