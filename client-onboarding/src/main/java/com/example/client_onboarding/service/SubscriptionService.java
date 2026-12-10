package com.example.client_onboarding.service;

import com.example.client_onboarding.entity.UserSubscription;
import com.example.client_onboarding.enums.SubscriptionStatus;
import com.example.client_onboarding.repository.UserSubscriptionRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Optional;

@Service
public class SubscriptionService {

    @Autowired
    private UserSubscriptionRepository userSubscriptionRepository;

    public Optional<UserSubscription> getEffectiveSubscription(Long userId) {

        return userSubscriptionRepository.findActiveSubscriptionsByPriority(
                        userId,
                        SubscriptionStatus.ACTIVE,
                        LocalDateTime.now()
                )
                .stream()
                .findFirst();
    }

}