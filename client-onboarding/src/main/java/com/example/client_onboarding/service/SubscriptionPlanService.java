package com.example.client_onboarding.service;

import com.example.client_onboarding.dto.SubscriptionPlanDto;
import com.example.client_onboarding.repository.SubscriptionPlanRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class SubscriptionPlanService {

    private final SubscriptionPlanRepository subscriptionPlanRepository;

    public List<SubscriptionPlanDto> getAllSubscriptionPlans() {
        return subscriptionPlanRepository
                .findAllByOrderByPriorityAsc()
                .stream()
                .map(SubscriptionPlanDto::from)
                .toList();
    }

    public List<SubscriptionPlanDto> getAllActiveSubscriptionPlans() {
        return subscriptionPlanRepository
                .findAllByActiveTrueOrderByPriorityAsc()
                .stream()
                .map(SubscriptionPlanDto::from)
                .toList();
    }
}