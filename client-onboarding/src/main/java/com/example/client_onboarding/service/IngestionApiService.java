package com.example.client_onboarding.service;

import com.example.client_onboarding.config.AppLimitsProperties;
import com.example.client_onboarding.dto.CreateIngestionApiKeyRequest;
import com.example.client_onboarding.dto.CreatedIngestionApiKeyResponse;
import com.example.client_onboarding.dto.IngestionApiKeyResponse;
import com.example.client_onboarding.entity.ClientEnvironment;
import com.example.client_onboarding.entity.IngestionApiKey;
import com.example.client_onboarding.repository.ClientEnvironmentRepository;
import com.example.client_onboarding.repository.IngestionApiKeyRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.security.SecureRandom;
import java.time.LocalDateTime;
import java.util.Base64;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class IngestionApiService {

    private final IngestionApiKeyRepository ingestionApiKeyRepository;
    private final ClientEnvironmentRepository clientEnvironmentRepository;
    private final AppLimitsProperties appLimitsProperties;
    private final PasswordEncoder passwordEncoder;

    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    @Transactional(readOnly = true)
    public List<IngestionApiKeyResponse> getAllApiKeys(Long environmentId, Long clientId) {

        clientEnvironmentRepository
                .findByIdAndClient_Id(environmentId, clientId)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND,
                        "Environment not found"
                ));

        LocalDateTime now = LocalDateTime.now();

        return ingestionApiKeyRepository
                .findAllByEnvironment_IdOrderByCreatedAtDesc(environmentId)
                .stream()
                .map(apiKey -> mapToResponse(apiKey, now))
                .toList();
    }

    @Transactional
    public CreatedIngestionApiKeyResponse createApiKey(Long environmentId, Long clientId, CreateIngestionApiKeyRequest request) {

        // Lock the environment row to prevent concurrent limit violations.
        ClientEnvironment environment = clientEnvironmentRepository
                .findOwnedEnvironmentForUpdate(environmentId, clientId)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND,
                        "Environment not found"
                ));

        if (!environment.isActive()) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "Cannot create an API key for an inactive environment"
            );
        }

        LocalDateTime now = LocalDateTime.now();

        LocalDateTime expiresAt = request.expiresAt();

        if (expiresAt == null) {
            expiresAt = now.plusDays(appLimitsProperties.getDefaultApiKeyValidityDays());
        }

        if (expiresAt.isAfter(now.plusDays(appLimitsProperties.getMaxApiKeyValidityDays()))) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "API key expiration cannot exceed 180 days"
            );
        }

        if (!expiresAt.isAfter(now)) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "API key expiration must be in the future"
            );
        }

        int maxApiKeys = appLimitsProperties.getMaxApiKeysPerEnvironment();

        long activeKeyCount = ingestionApiKeyRepository.countActiveKeys(environmentId, now);

        if (activeKeyCount >= maxApiKeys) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "Maximum API keys limit reached for this environment"
            );
        }

        String keyName = request.keyName().trim();

        if (ingestionApiKeyRepository.existsByEnvironment_IdAndKeyName(environmentId, keyName)) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "An API key with this name already exists in this environment"
            );
        }

        String keyId = "ik_" + UUID.randomUUID().toString().replace("-", "");

        String secret = generateSecret();

        IngestionApiKey apiKey = IngestionApiKey.builder()
                .keyId(keyId)
                .secretHash(passwordEncoder.encode(secret))
                .keyName(keyName)
                .environment(environment)
                .expiresAt(expiresAt)
                .build();

        IngestionApiKey savedApiKey = ingestionApiKeyRepository.saveAndFlush(apiKey);

        return new CreatedIngestionApiKeyResponse(
                savedApiKey.getKeyId(),
                savedApiKey.getKeyName(),
                secret,
                savedApiKey.getCreatedAt()
        );
    }

    @Transactional
    public IngestionApiKeyResponse revokeApiKey(Long environmentId, Long clientId, String keyId) {

        IngestionApiKey apiKey = ingestionApiKeyRepository
                .findByKeyIdAndEnvironment_IdAndEnvironment_Client_Id(keyId, environmentId, clientId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "API key not found"));

        if (apiKey.getRevokedAt() == null) {
            apiKey.setRevokedAt(LocalDateTime.now());
            apiKey = ingestionApiKeyRepository.save(apiKey);
        }

        return mapToResponse(apiKey, LocalDateTime.now());
    }

    @Transactional
    public void deleteApiKey(Long environmentId, Long clientId, String keyId) {

        IngestionApiKey apiKey = ingestionApiKeyRepository
                .findByKeyIdAndEnvironment_IdAndEnvironment_Client_Id(keyId, environmentId, clientId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "API key not found"));

        ingestionApiKeyRepository.delete(apiKey);
    }

    private String generateSecret() {

        byte[] randomBytes = new byte[32];
        SECURE_RANDOM.nextBytes(randomBytes);

        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(randomBytes);
    }

    private IngestionApiKeyResponse mapToResponse(
            IngestionApiKey apiKey,
            LocalDateTime now
    ) {

        String status;

        if (apiKey.getRevokedAt() != null) {
            status = "REVOKED";
        } else if (apiKey.getExpiresAt() != null && !apiKey.getExpiresAt().isAfter(now)) {
            status = "EXPIRED";
        } else {
            status = "ACTIVE";
        }

        return new IngestionApiKeyResponse(
                apiKey.getKeyId(),
                apiKey.getKeyName(),
                status,
                apiKey.getCreatedAt(),
                apiKey.getExpiresAt(),
                apiKey.getRevokedAt(),
                apiKey.getLastUsedAt()
        );
    }

    private boolean isKeyActive(IngestionApiKey key) {
        return key.getRevokedAt() == null &&
                (key.getExpiresAt() == null ||
                        key.getExpiresAt().isAfter(LocalDateTime.now()));
    }
}