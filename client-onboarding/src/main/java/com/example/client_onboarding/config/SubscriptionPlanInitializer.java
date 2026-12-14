package com.example.client_onboarding.config;

import com.example.client_onboarding.enums.PlanCode;
import com.example.client_onboarding.entity.SubscriptionPlan;
import com.example.client_onboarding.repository.SubscriptionPlanRepository;

import lombok.RequiredArgsConstructor;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.math.BigDecimal;

@Configuration
@RequiredArgsConstructor
public class SubscriptionPlanInitializer {

    private final SubscriptionPlanRepository planRepository;

    @Bean
    public CommandLineRunner initializeSubscriptionPlans() {

        return args -> {

            createPlan(
                    PlanCode.FREE,
                    "Free Plan",
                    1,
                    1L * 1024 * 1024 * 1024,
                    BigDecimal.ZERO,
                    30,
                    1
            );

            createPlan(
                    PlanCode.STANDARD,
                    "Standard Plan",
                    3,
                    10L * 1024 * 1024 * 1024,
                    new BigDecimal("499"),
                    30,
                    2
            );

            createPlan(
                    PlanCode.PRO,
                    "Pro Plan",
                    10,
                    100L * 1024 * 1024 * 1024,
                    new BigDecimal("1499"),
                    30,
                    3
            );

            createPlan(
                    PlanCode.ENTERPRISE,
                    "Enterprise Plan",
                    Integer.MAX_VALUE,
                    Long.MAX_VALUE,
                    BigDecimal.ZERO,
                    0,
                    4
            );
        };
    }

    private void createPlan(
            PlanCode code,
            String name,
            Integer maxEnvironments,
            Long storageLimit,
            BigDecimal price,
            Integer durationDays,
            Integer priority) {

        if (planRepository.existsByCode(code)) {
            return;
        }

        SubscriptionPlan plan = new SubscriptionPlan();

        plan.setCode(code);
        plan.setName(name);
        plan.setMaxEnvironments(maxEnvironments);
        plan.setStorageLimitBytes(storageLimit);
        plan.setMonthlyPrice(price);
        plan.setDurationDays(durationDays);
        plan.setPriority(priority);

        planRepository.save(plan);
    }
}
