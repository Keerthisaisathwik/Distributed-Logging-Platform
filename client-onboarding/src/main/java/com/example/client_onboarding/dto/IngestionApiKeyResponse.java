package com.example.client_onboarding.dto;

import java.time.LocalDateTime;

public record IngestionApiKeyResponse(
        String keyId,
        String keyName,
        String status,
        LocalDateTime createdAt,
        LocalDateTime expiresAt,
        LocalDateTime revokedAt,
        LocalDateTime lastUsedAt
) {}