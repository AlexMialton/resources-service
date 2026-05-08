package by.javaguru.resources.service.impl;

import by.javaguru.jdmik17.common.resources.ResourcesCheckCommand;
import by.javaguru.jdmik17.common.resources.ResourcesCheckEvent;
import by.javaguru.jdmik17.common.util.KafkaKeyUtils;
import by.javaguru.jdmik17.common.util.TopicNamingUtils;
import by.javaguru.resources.kafka.producer.BaseProducer;
import by.javaguru.resources.service.ResourcesService;
import java.util.Locale;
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
    public void checkAvailability(ResourcesCheckCommand command) {

        String serviceToSend = command.type().toLowerCase(Locale.ROOT);

        String topicName = TopicNamingUtils.buildTopicName(serviceToSend);
        String messageId = KafkaKeyUtils.buildKey(command.requestId(), serviceToSend);

        var event = new ResourcesCheckEvent(new Random().nextLong(), command.requestId(), new Random().nextBoolean());

        producer.sendResourcesCheckEvent(messageId, topicName, event);
    }
}
