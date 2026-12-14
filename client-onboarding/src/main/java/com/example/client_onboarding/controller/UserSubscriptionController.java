package com.example.client_onboarding.controller;

import com.example.client_onboarding.dto.AddSubscriptionRequestDto;
import com.example.client_onboarding.dto.UserSubscriptionDto;
import com.example.client_onboarding.entity.User;
import com.example.client_onboarding.exception.GenericException;
import com.example.client_onboarding.dto.APISuccessResponse;
import com.example.client_onboarding.service.UserSubscriptionService;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/user/user-subscriptions")
@RequiredArgsConstructor
public class UserSubscriptionController {

    private final UserSubscriptionService userSubscriptionService;

    @GetMapping("/active")
    public ResponseEntity<APISuccessResponse<List<UserSubscriptionDto>>> getAllActiveSubscriptionPlansOfUser(@AuthenticationPrincipal User user) throws GenericException {

        List<UserSubscriptionDto> subscriptions = userSubscriptionService.getAllActiveSubscriptionPlansOfUser(user);

        return new ResponseEntity<>(
                APISuccessResponse.<List<UserSubscriptionDto>>builder()
                        .data(subscriptions)
                        .build(),
                HttpStatus.OK
        );
    }

    @GetMapping("/history")
    public ResponseEntity<APISuccessResponse<List<UserSubscriptionDto>>> getAllSubscriptionPlansOfUser(@AuthenticationPrincipal User user) throws GenericException {

        List<UserSubscriptionDto> subscriptions = userSubscriptionService.getAllSubscriptionPlansOfUser(user);

        return new ResponseEntity<>(
                APISuccessResponse.<List<UserSubscriptionDto>>builder()
                        .data(subscriptions)
                        .build(),
                HttpStatus.OK
        );
    }

    @PostMapping
    public ResponseEntity<APISuccessResponse<UserSubscriptionDto>> addSubscription(@RequestBody AddSubscriptionRequestDto request, @AuthenticationPrincipal User user) {

        UserSubscriptionDto subscription = userSubscriptionService.addSubscription(request.planId(), user);

        return new ResponseEntity<>(
                APISuccessResponse.<UserSubscriptionDto>builder()
                        .data(subscription)
                        .build(),
                HttpStatus.CREATED
        );
    }

    @PatchMapping("/{subscriptionId}/activate")
    public ResponseEntity<APISuccessResponse<UserSubscriptionDto>> activateSubscription(@PathVariable Long subscriptionId) {

        UserSubscriptionDto subscription = userSubscriptionService.activateSubscription(subscriptionId);

        return new ResponseEntity<>(
                APISuccessResponse.<UserSubscriptionDto>builder()
                        .data(subscription)
                        .build(),
                HttpStatus.OK
        );
    }
}