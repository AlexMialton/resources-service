package by.javaguru.resources.kafka.handler;

import by.javaguru.jdmik17.common.resources.ResourcesCheckCommand;
import by.javaguru.resources.service.ResourcesService;
import io.micrometer.tracing.Tracer;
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
    private final Tracer tracer;

    @KafkaListener(topics = "${app.kafka-topics.resources-topic}", groupId = "resources-group")
    public void handleResourcesCheckCommand(
            @Payload ResourcesCheckCommand command,
            @Header(KafkaHeaders.RECEIVED_KEY) String messageKey,
            @Header(value = "traceId", required = false) String traceId) {

        log.info("Received ResourcesCheckCommand with key: {}", messageKey);

        if (traceId != null && tracer.currentSpan() != null) {
            tracer.currentSpan().tag("kafka.traceId", traceId);
        }

        resourcesService.checkAvailability(command, messageKey);
        log.info("Processed ResourcesCheckCommand with key: {}", messageKey);
    }
}
