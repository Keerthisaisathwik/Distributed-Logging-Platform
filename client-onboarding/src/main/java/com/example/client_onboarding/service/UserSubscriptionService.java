package com.example.client_onboarding.service;

import com.example.client_onboarding.dto.UserSubscriptionDto;
import com.example.client_onboarding.entity.SubscriptionPlan;
import com.example.client_onboarding.entity.User;
import com.example.client_onboarding.entity.UserSubscription;
import com.example.client_onboarding.enums.SubscriptionStatus;
import com.example.client_onboarding.repository.SubscriptionPlanRepository;
import com.example.client_onboarding.repository.UserSubscriptionRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.time.LocalDateTime;
import java.util.List;

@Service
@RequiredArgsConstructor
public class UserSubscriptionService {

    private final UserSubscriptionRepository userSubscriptionRepository;

    private final SubscriptionPlanRepository subscriptionPlanRepository;

    @Transactional(readOnly = true)
    public List<UserSubscriptionDto> getAllActiveSubscriptionPlansOfUser(
            User user) {

        return userSubscriptionRepository
                .findAllByUserAndStatusAndExpiresAtAfterOrderByExpiresAtAsc(
                        user,
                        SubscriptionStatus.ACTIVE,
                        LocalDateTime.now()
                )
                .stream()
                .map(UserSubscriptionDto::from)
                .toList();
    }

    @Transactional(readOnly = true)
    public List<UserSubscriptionDto> getAllSubscriptionPlansOfUser(
            User user) {

        return userSubscriptionRepository
                .findAllByUserOrderByPurchasedAtDesc(user)
                .stream()
                .map(UserSubscriptionDto::from)
                .toList();
    }

    @Transactional
    public UserSubscriptionDto activateSubscription(Long subscriptionId) {

        UserSubscription subscription = userSubscriptionRepository
                .findById(subscriptionId)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND,
                        "Subscription not found"
                ));

        if (subscription.getStatus() != SubscriptionStatus.PENDING) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "Only pending subscriptions can be activated"
            );
        }

        LocalDateTime now = LocalDateTime.now();

        SubscriptionPlan plan = subscription.getPlan();

        subscription.setStartedAt(now);
        subscription.setExpiresAt(now.plusDays(plan.getDurationDays()));
        subscription.setStatus(SubscriptionStatus.ACTIVE);

        UserSubscription savedSubscription =
                userSubscriptionRepository.save(subscription);

        return UserSubscriptionDto.from(savedSubscription);
    }

    @Transactional
    public UserSubscriptionDto addSubscription(
            Long planId,
            User user) {

        SubscriptionPlan plan = subscriptionPlanRepository
                .findByIdAndActiveTrue(planId)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND,
                        "Subscription plan not found or inactive"
                ));

        UserSubscription subscription = UserSubscription.builder()
                .user(user)
                .plan(plan)
                .status(SubscriptionStatus.PENDING)
                .purchasedAt(LocalDateTime.now())
                .build();

        UserSubscription savedSubscription =
                userSubscriptionRepository.save(subscription);

        return UserSubscriptionDto.from(savedSubscription);
    }
}