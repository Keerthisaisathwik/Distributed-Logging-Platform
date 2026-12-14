package com.example.client_onboarding.dto;

import com.example.client_onboarding.entity.UserSubscription;
import com.example.client_onboarding.enums.SubscriptionStatus;

import java.time.LocalDateTime;

public record UserSubscriptionDto(
        Long id,
        SubscriptionPlanDto plan,
        SubscriptionStatus status,
        LocalDateTime purchasedAt,
        LocalDateTime startedAt,
        LocalDateTime expiresAt
) {

    public static UserSubscriptionDto from(UserSubscription subscription) {
        return new UserSubscriptionDto(
                subscription.getId(),
                SubscriptionPlanDto.from(subscription.getPlan()),
                subscription.getStatus(),
                subscription.getPurchasedAt(),
                subscription.getStartedAt(),
                subscription.getExpiresAt()
        );
    }
}