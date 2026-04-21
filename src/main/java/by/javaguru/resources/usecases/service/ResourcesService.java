package by.javaguru.resources.usecases.service;

import org.openapitools.model.ResourcesCreateDto;
import org.openapitools.model.ResourcesResponseDto;

public interface ResourcesService {

    ResourcesResponseDto checkAvailability(ResourcesCreateDto request);
}
