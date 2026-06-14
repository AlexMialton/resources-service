package by.javaguru.resources.service;

import static by.javaguru.jdmik17.common.ServiceName.EDUCATION;
import static by.javaguru.jdmik17.common.util.TopicNamingUtils.buildSagaType;
import static by.javaguru.jdmik17.common.util.TopicNamingUtils.buildTopicName;

import by.javaguru.jdmik17.common.ServiceName;
import by.javaguru.jdmik17.common.resources.ResourcesCheckCommand;
import by.javaguru.jdmik17.common.resources.ResourcesCheckEvent;
import by.javaguru.resources.kafka.producer.BaseProducer;
import java.time.temporal.ChronoUnit;
import java.util.Random;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class ResourcesServiceImpl implements ResourcesService {

    private final BaseProducer producer;

    @Override
    public void checkAvailability(ResourcesCheckCommand command, String messageKey) {

        boolean passed = ChronoUnit.DAYS.between(command.periodFrom(), command.periodTo()) < 10;

        log.info("Processing resources check for requestId: {}, passed: {}", command.requestId(), passed);

        var event = buildEvent(command.requestId(), passed);
        var topicName = buildTopicName(buildSagaType(ServiceName.valueOf(command.type())));
        producer.sendResourcesCheckEvent(event, messageKey, topicName);
    }

    private ResourcesCheckEvent buildEvent(Long requestId, boolean passed) {
        return ResourcesCheckEvent.builder()
                .withId(new Random().nextLong())
                .withRequestId(requestId)
                .withPassed(passed)
                .build();
    }
}
