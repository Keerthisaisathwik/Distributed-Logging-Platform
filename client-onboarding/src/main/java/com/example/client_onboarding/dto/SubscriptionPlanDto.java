package com.example.client_onboarding.dto;

import com.example.client_onboarding.entity.SubscriptionPlan;
import com.example.client_onboarding.enums.PlanCode;

import java.math.BigDecimal;

public record SubscriptionPlanDto(
        Long id,
        PlanCode code,
        String name,
        Integer maxEnvironments,
        Long storageLimitBytes,
        BigDecimal monthlyPrice,
        Integer durationDays,
        Integer priority,
        Boolean active
) {

    public static SubscriptionPlanDto from(SubscriptionPlan plan) {
        return new SubscriptionPlanDto(
                plan.getId(),
                plan.getCode(),
                plan.getName(),
                plan.getMaxEnvironments(),
                plan.getStorageLimitBytes(),
                plan.getMonthlyPrice(),
                plan.getDurationDays(),
                plan.getPriority(),
                plan.getActive()
        );
    }
}
