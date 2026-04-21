package by.javaguru.resources.api.controller;

import by.javaguru.resources.generated.ApiApi;
import by.javaguru.resources.usecases.service.ResourcesService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.openapitools.model.ResourcesCreateDto;
import org.openapitools.model.ResourcesResponseDto;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/v1/resources/check")
@Slf4j
public class ResourcesApiController implements ApiApi {

    private final ResourcesService service;

    @PostMapping
    @ApiResponse(responseCode = "201", description = "Request successfully created")
    @ApiResponse(responseCode = "400", description = "Invalid input data")
    @Operation(summary = "Request Availability Check")
    @Override
    public ResponseEntity<ResourcesResponseDto> checkResources(ResourcesCreateDto resourcesCreateDto) {
        log.debug("Input data for creating availability request: {} ", resourcesCreateDto);
        ResourcesResponseDto responseRequest = service.checkAvailability(resourcesCreateDto);

        return new ResponseEntity<>(responseRequest, HttpStatus.CREATED);
    }
}
