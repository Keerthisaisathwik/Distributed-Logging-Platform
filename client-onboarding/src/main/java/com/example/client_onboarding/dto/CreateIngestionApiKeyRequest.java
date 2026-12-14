package com.example.client_onboarding.dto;

import jakarta.validation.constraints.Future;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import java.time.LocalDateTime;

public record CreateIngestionApiKeyRequest(

        @NotBlank
        @Size(max = 100)
        String keyName,

        @Future
        LocalDateTime expiresAt

) {}