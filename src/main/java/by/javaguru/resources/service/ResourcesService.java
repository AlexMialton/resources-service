package by.javaguru.resources.service;

import by.javaguru.jdmik17.common.resources.ResourcesCheckCommand;

public interface ResourcesService {

    void checkAvailability(ResourcesCheckCommand command, String messageKey);
}
