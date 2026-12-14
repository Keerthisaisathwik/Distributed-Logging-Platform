package com.example.client_onboarding.controller;

import com.example.client_onboarding.dto.SubscriptionPlanDto;
import com.example.client_onboarding.dto.APISuccessResponse;
import com.example.client_onboarding.service.SubscriptionPlanService;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/user/subscription-plans")
@RequiredArgsConstructor
public class SubscriptionPlanController {

    private final SubscriptionPlanService subscriptionPlanService;

    @GetMapping
    public ResponseEntity<APISuccessResponse<List<SubscriptionPlanDto>>> getAllSubscriptionPlans() {

        List<SubscriptionPlanDto> plans = subscriptionPlanService.getAllSubscriptionPlans();

        return new ResponseEntity<>(
                APISuccessResponse.<List<SubscriptionPlanDto>>builder()
                        .data(plans)
                        .build(),
                HttpStatus.OK
        );
    }

    @GetMapping("/active")
    public ResponseEntity<APISuccessResponse<List<SubscriptionPlanDto>>> getAllActiveSubscriptionPlans() {

        List<SubscriptionPlanDto> plans = subscriptionPlanService.getAllActiveSubscriptionPlans();

        return new ResponseEntity<>(
                APISuccessResponse.<List<SubscriptionPlanDto>>builder()
                        .data(plans)
                        .build(),
                HttpStatus.OK
        );
    }
}