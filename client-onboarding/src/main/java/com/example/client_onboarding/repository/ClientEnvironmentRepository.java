package com.example.client_onboarding.repository;

import com.example.client_onboarding.entity.ClientEnvironment;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;

public interface ClientEnvironmentRepository extends JpaRepository<ClientEnvironment, Long> {

    long countByClient_Id(Long clientId);

    List<ClientEnvironment> findAllByClient_IdOrderByCreatedAtDesc(Long clientId);

    Optional<ClientEnvironment> findByIdAndClient_Id(Long environmentId, Long clientId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
        SELECT e
        FROM ClientEnvironment e
        WHERE e.id = :environmentId
        AND e.client.id = :clientId
        """)
    Optional<ClientEnvironment> findOwnedEnvironmentForUpdate(
            @Param("environmentId") Long environmentId,
            @Param("clientId") Long clientId
    );
}