package com.example.client_onboarding.dto;

import java.time.LocalDateTime;

public record ClientEnvironmentResponse(
        Long id,
        String name,
        String description,
        boolean isActive,
        LocalDateTime createdAt
) {}