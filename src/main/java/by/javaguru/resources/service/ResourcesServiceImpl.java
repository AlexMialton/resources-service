package by.javaguru.resources.service;

import by.javaguru.jdmik17.common.ServiceName;
import by.javaguru.jdmik17.common.resources.ResourcesCheckCommand;
import by.javaguru.jdmik17.common.resources.ResourcesFailedEvent;
import by.javaguru.jdmik17.common.resources.ResourcesPassedEvent;
import by.javaguru.jdmik17.common.resources.interfaces.ResourcesCheckDecision;
import by.javaguru.jdmik17.common.util.KafkaKeyUtils;
import by.javaguru.resources.kafka.producer.BaseProducer;
import java.time.temporal.ChronoUnit;
import java.util.Locale;
import java.util.Random;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class ResourcesServiceImpl implements ResourcesService {

    private final BaseProducer producer;

    @Value("${app.kafka-topics.saga-inbox.resources-topic.name}")
    private String topicToSend;

    @Override
    public void checkAvailability(ResourcesCheckCommand command) {

        boolean passed = ChronoUnit.DAYS.between(command.periodTo(), command.periodFrom()) < 10;

        log.info("Processing resources check for requestId: {}, passed: {}", command.requestId(), passed);

        String messageId = KafkaKeyUtils.buildKey(
                command.requestId(), ServiceName.RESOURCES.name().toLowerCase(Locale.ROOT));

        var event = buildEvent(command.requestId(), passed);

        producer.sendResourcesCheckEvent(messageId, topicToSend, event);
    }

    private ResourcesCheckDecision buildEvent(Long requestId, boolean passed) {
        return passed
                ? ResourcesPassedEvent.builder()
                        .withId(new Random().nextLong())
                        .withRequestId(requestId)
                        .build()
                : ResourcesFailedEvent.builder()
                        .withId(new Random().nextLong())
                        .withRequestId(requestId)
                        .build();
    }
}
