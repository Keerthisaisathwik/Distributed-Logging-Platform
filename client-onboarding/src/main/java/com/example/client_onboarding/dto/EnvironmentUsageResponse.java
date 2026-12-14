package com.example.client_onboarding.dto;

public record EnvironmentUsageResponse(
        long currentEnvironments,
        int maxEnvironments,
        long remainingEnvironments
) {}