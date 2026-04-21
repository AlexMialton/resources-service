package by.javaguru.resources.usecases.service.impl;

import by.javaguru.resources.usecases.service.ResourcesService;
import java.util.Random;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.openapitools.model.ResourcesCreateDto;
import org.openapitools.model.ResourcesResponseDto;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class ResourcesServiceImpl implements ResourcesService {

    @Override
    public ResourcesResponseDto checkAvailability(ResourcesCreateDto request) {
        return new ResourcesResponseDto()
                .id(1L)
                .requestId(request.getRequestId())
                .passed(new Random().nextBoolean());
    }
}
