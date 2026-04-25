package pact.provider;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import au.com.dius.pact.provider.junit5.HttpTestTarget;
import au.com.dius.pact.provider.junit5.PactVerificationContext;
import au.com.dius.pact.provider.junitsupport.IgnoreNoPactsToVerify;
import au.com.dius.pact.provider.junitsupport.Provider;
import au.com.dius.pact.provider.junitsupport.State;
import au.com.dius.pact.provider.spring.junit5.PactVerificationSpringProvider;
import by.javaguru.resources.usecases.service.ResourcesService;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;
import org.openapitools.model.ResourcesCreateDto;
import org.openapitools.model.ResourcesResponseDto;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

@Slf4j
@Provider("jdmik17.amialton.resources.service")
@TestPropertySource(
        properties = {
            "spring.config.import=optional:configserver:",
            "spring.cloud.config.enabled=false",
            "eureka.client.enabled=false"
        })
@IgnoreNoPactsToVerify
@SpringBootTest(
        classes = by.javaguru.resources.ResourcesServiceApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@au.com.dius.pact.provider.junitsupport.loader.PactFolder("pacts")
public class ResourcesServicePactIT {

    @LocalServerPort
    private int serverPort;

    @MockitoBean
    private ResourcesService requestService;

    @BeforeEach
    void setup(PactVerificationContext context) {
        if (context != null) {
            context.setTarget(new HttpTestTarget("localhost", serverPort));
        }
    }

    @TestTemplate
    @ExtendWith(PactVerificationSpringProvider.class)
    void pactVerificationTestTemplate(PactVerificationContext context) {
        if (context != null) {
            context.verifyInteraction();
        }
    }

    @State("Provider is ready to create a new availability check request")
    void setupCheckPassed() {
        when(requestService.checkAvailability(any(ResourcesCreateDto.class)))
                .thenReturn(new ResourcesResponseDto().id(10L).requestId(1L).passed(true));
    }

    @State("Provider is NOT ready to create a new availability check request")
    void setupCheckNotPassed() {
        when(requestService.checkAvailability(any(ResourcesCreateDto.class)))
                .thenReturn(new ResourcesResponseDto().id(1L).requestId(1L).passed(false));
    }
}
