package com.example.client_onboarding.dto;

import java.time.LocalDateTime;

public record CreatedIngestionApiKeyResponse(
        String keyId,
        String keyName,
        String secret,
        LocalDateTime createdAt
) {}