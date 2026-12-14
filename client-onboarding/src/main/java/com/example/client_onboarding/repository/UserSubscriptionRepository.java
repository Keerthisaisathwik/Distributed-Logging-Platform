package com.example.client_onboarding.repository;

import com.example.client_onboarding.entity.User;
import com.example.client_onboarding.entity.UserSubscription;
import com.example.client_onboarding.enums.SubscriptionStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

public interface UserSubscriptionRepository extends JpaRepository<UserSubscription, Long> {

    Optional<UserSubscription> findByUserIdAndStatus(Long userId, SubscriptionStatus status);

    @Query("""
    SELECT us
    FROM UserSubscription us
    JOIN FETCH us.plan
    WHERE us.user.id = :userId
    AND us.status = :status
    AND us.expiresAt > :now
    ORDER BY us.plan.priority DESC
    """)
    List<UserSubscription> findActiveSubscriptionsByPriority(Long userId, SubscriptionStatus status, LocalDateTime now);

    List<UserSubscription> findAllByUserAndStatusAndExpiresAtAfterOrderByExpiresAtAsc(User user, SubscriptionStatus status, LocalDateTime now);

    List<UserSubscription> findAllByUserOrderByPurchasedAtDesc(User user);

    Optional<UserSubscription> findByIdAndUser(Long id, User user);

    List<UserSubscription> findByUser_IdAndStatus(Long userId, SubscriptionStatus status);
}