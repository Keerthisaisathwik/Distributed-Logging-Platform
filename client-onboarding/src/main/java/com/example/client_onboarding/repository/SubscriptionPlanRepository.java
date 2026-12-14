package com.example.client_onboarding.repository;

import com.example.client_onboarding.entity.SubscriptionPlan;
import com.example.client_onboarding.enums.PlanCode;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface SubscriptionPlanRepository extends JpaRepository<SubscriptionPlan, Long> {

    boolean existsByCode(PlanCode code);

    Optional<SubscriptionPlan> findByCode(PlanCode code);

    List<SubscriptionPlan> findAllByOrderByPriorityAsc();

    List<SubscriptionPlan> findAllByActiveTrueOrderByPriorityAsc();

    Optional<SubscriptionPlan> findByIdAndActiveTrue(Long id);
}