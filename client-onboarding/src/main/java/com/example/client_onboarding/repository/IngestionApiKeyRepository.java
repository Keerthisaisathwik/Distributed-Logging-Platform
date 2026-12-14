package com.example.client_onboarding.repository;

import com.example.client_onboarding.entity.IngestionApiKey;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

public interface IngestionApiKeyRepository
        extends JpaRepository<IngestionApiKey, Long> {

    List<IngestionApiKey> findAllByEnvironment_IdOrderByCreatedAtDesc(
            Long environmentId
    );

    boolean existsByEnvironment_IdAndKeyName(
            Long environmentId,
            String keyName
    );

    Optional<IngestionApiKey> findByKeyIdAndEnvironment_IdAndEnvironment_Client_Id(
            String keyId,
            Long environmentId,
            Long clientId
    );

    @Query("""
            SELECT COUNT(k)
            FROM IngestionApiKey k
            WHERE k.environment.id = :environmentId
            AND k.revokedAt IS NULL
            AND (k.expiresAt IS NULL OR k.expiresAt > :now)
            """)
    long countActiveKeys(
            @Param("environmentId") Long environmentId,
            @Param("now") LocalDateTime now
    );
}