package com.example.client_onboarding.repository;

import com.example.client_onboarding.entity.User;
import com.example.client_onboarding.enums.AuthProviderType;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

public interface UserRepository extends JpaRepository<User, Long> {

    Optional<User> findByEmail(String email);

    User findByProviderTypeAndProviderId(AuthProviderType providerType, String provider);

    List<User> findByIsVerifiedFalse();

    @Modifying
    @Query("""
            DELETE FROM User u
            WHERE u.isVerified = false
            AND u.createdAt <= :expiryTime
            """)
    int deleteExpiredUnverifiedUsers(@Param("expiryTime") LocalDateTime expiryTime);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT u FROM User u WHERE u.id = :id")
    Optional<User> findByIdForUpdate(@Param("id") Long id);
}

