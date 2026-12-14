package com.example.client_onboarding.controller;

import com.example.client_onboarding.dto.CreateIngestionApiKeyRequest;
import com.example.client_onboarding.dto.CreatedIngestionApiKeyResponse;
import com.example.client_onboarding.dto.IngestionApiKeyResponse;
import com.example.client_onboarding.service.IngestionApiService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/user/environment/{environmentId}/ingestion-api-keys")
@RequiredArgsConstructor
@Validated
public class IngestionApiController {

    private final IngestionApiService ingestionApiService;

    @GetMapping
    public ResponseEntity<List<IngestionApiKeyResponse>> getAllApiKeys(@PathVariable Long environmentId, @AuthenticationPrincipal(expression = "id") Long clientId) {

        return ResponseEntity.ok(ingestionApiService.getAllApiKeys(environmentId, clientId));
    }

    @PostMapping
    public ResponseEntity<CreatedIngestionApiKeyResponse> createApiKey(
            @PathVariable Long environmentId,
            @AuthenticationPrincipal(expression = "id") Long clientId,
            @Valid @RequestBody CreateIngestionApiKeyRequest request
    ) {

        return ResponseEntity
                .status(HttpStatus.CREATED)
                .body(ingestionApiService.createApiKey(environmentId, clientId, request));
    }

    @PatchMapping("/{keyId}/revoke")
    public ResponseEntity<IngestionApiKeyResponse> revokeApiKey(
            @PathVariable Long environmentId,
            @PathVariable String keyId,
            @AuthenticationPrincipal(expression = "id") Long clientId
    ) {

        return ResponseEntity.ok(ingestionApiService.revokeApiKey(environmentId, clientId, keyId));
    }

    @DeleteMapping("/{keyId}")
    public ResponseEntity<Void> deleteApiKey(
            @PathVariable Long environmentId,
            @PathVariable String keyId,
            @AuthenticationPrincipal(expression = "id") Long clientId
    ) {

        ingestionApiService.deleteApiKey(environmentId, clientId, keyId);

        return ResponseEntity.noContent().build();
    }
}