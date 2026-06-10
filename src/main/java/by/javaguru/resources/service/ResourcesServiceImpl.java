package by.javaguru.resources.service;

import by.javaguru.jdmik17.common.ServiceName;
import by.javaguru.jdmik17.common.resources.ResourcesCheckCommand;
import by.javaguru.jdmik17.common.resources.ResourcesCheckEvent;
import by.javaguru.jdmik17.common.util.KafkaKeyUtils;
import by.javaguru.resources.kafka.producer.BaseProducer;
import java.time.temporal.ChronoUnit;
import java.util.Locale;
import java.util.Random;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import static by.javaguru.jdmik17.common.ServiceName.ACCOUNTING;
import static by.javaguru.jdmik17.common.ServiceName.RESOURCES;
import static by.javaguru.jdmik17.common.util.TopicNamingUtils.buildSagaType;
import static by.javaguru.jdmik17.common.util.TopicNamingUtils.buildTopicName;

@Service
@RequiredArgsConstructor
@Slf4j
public class ResourcesServiceImpl implements ResourcesService {

    private final BaseProducer producer;


    @Override
    public void checkAvailability(ResourcesCheckCommand command) {

        boolean passed = ChronoUnit.DAYS.between(command.periodTo(), command.periodFrom()) < 10;

        log.info("Processing resources check for requestId: {}, passed: {}", command.requestId(), passed);

        String messageId = KafkaKeyUtils.buildKey(
                command.requestId(), RESOURCES.name().toLowerCase(Locale.ROOT));

        var event = buildEvent(command.requestId(), passed);

        var topicName = buildTopicName(buildSagaType(RESOURCES));
        producer.sendResourcesCheckEvent(messageId, topicName, event);
    }

    private ResourcesCheckEvent buildEvent(Long requestId, boolean passed) {
        return ResourcesCheckEvent.builder()
                .withId(new Random().nextLong())
                .withRequestId(requestId)
                .withPassed(passed)
                .build();
    }
}
