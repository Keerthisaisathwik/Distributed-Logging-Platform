package com.example.client_onboarding.service;

import com.example.client_onboarding.dto.*;
import com.example.client_onboarding.entity.*;
import com.example.client_onboarding.enums.*;
import com.example.client_onboarding.repository.*;

import lombok.RequiredArgsConstructor;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.Comparator;
import java.util.List;

@Service
@RequiredArgsConstructor
public class ClientEnvironmentService {

    private final ClientEnvironmentRepository environmentRepository;
    private final UserSubscriptionRepository userSubscriptionRepository;
    private final UserRepository userRepository;


    @Transactional(readOnly = true)
    public EnvironmentUsageResponse getEnvironmentUsage(Long clientId) {

        UserSubscription subscription = getHighestPrioritySubscription(clientId);

        long currentEnvironments = environmentRepository.countByClient_Id(clientId);

        int maxEnvironments = subscription.getPlan().getMaxEnvironments();

        return new EnvironmentUsageResponse(
                currentEnvironments,
                maxEnvironments,
                Math.max(0, maxEnvironments - currentEnvironments)
        );
    }


    @Transactional
    public ClientEnvironmentResponse createEnvironment(
            Long clientId,
            CreateEnvironmentRequest request
    ) {

        // Lock the client row to prevent concurrent environment creation
        User client = userRepository.findByIdForUpdate(clientId)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND, "Client not found"
                ));

        UserSubscription subscription = getHighestPrioritySubscription(clientId);

        int maxEnvironments = subscription.getPlan().getMaxEnvironments();

        long currentEnvironments = environmentRepository.countByClient_Id(clientId);

        if (currentEnvironments >= maxEnvironments) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "Environment limit reached. Your current plan allows " + maxEnvironments + " environments."
            );
        }

        ClientEnvironment environment = ClientEnvironment.builder()
                .name(request.name())
                .description(request.description())
                .client(client)
                .build();

        ClientEnvironment saved = environmentRepository.save(environment);

        return new ClientEnvironmentResponse(
                saved.getId(),
                saved.getName(),
                saved.getDescription(),
                saved.isActive(),
                saved.getCreatedAt()
        );
    }


    private UserSubscription getHighestPrioritySubscription(Long clientId) {

        List<UserSubscription> activeSubscriptions = userSubscriptionRepository.findByUser_IdAndStatus(clientId, SubscriptionStatus.ACTIVE);

        return activeSubscriptions.stream()
                .max(Comparator.comparingInt(
                        subscription -> subscription.getPlan().getPriority()
                ))
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.FORBIDDEN,
                        "You don't have an active subscription."
                ));
    }

    @Transactional(readOnly = true)
    public List<ClientEnvironmentResponse> getAllEnvironments(Long clientId) {

        return environmentRepository
                .findAllByClient_IdOrderByCreatedAtDesc(clientId)
                .stream()
                .map(environment -> new ClientEnvironmentResponse(
                        environment.getId(),
                        environment.getName(),
                        environment.getDescription(),
                        environment.isActive(),
                        environment.getCreatedAt()
                ))
                .toList();
    }
}