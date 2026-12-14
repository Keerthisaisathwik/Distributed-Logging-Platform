package com.example.client_onboarding.controller;

import com.example.client_onboarding.dto.*;
import com.example.client_onboarding.entity.User;
import com.example.client_onboarding.service.ClientEnvironmentService;

import jakarta.validation.Valid;

import lombok.RequiredArgsConstructor;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/user/environments")
@RequiredArgsConstructor
public class ClientEnvironmentController {

    private final ClientEnvironmentService environmentService;


    @GetMapping("/usage")
    public ResponseEntity<EnvironmentUsageResponse> getEnvironmentUsage(@AuthenticationPrincipal User client) {

        return ResponseEntity.ok(environmentService.getEnvironmentUsage(client.getId()));
    }


    @PostMapping
    public ResponseEntity<ClientEnvironmentResponse> createEnvironment(@AuthenticationPrincipal User client, @Valid @RequestBody CreateEnvironmentRequest request) {

        return ResponseEntity.status(HttpStatus.CREATED).body(environmentService.createEnvironment(client.getId(), request));
    }

    @GetMapping
    public ResponseEntity<List<ClientEnvironmentResponse>> getAllEnvironments(@AuthenticationPrincipal User client) {

        return ResponseEntity.ok(environmentService.getAllEnvironments(client.getId()));
    }
}