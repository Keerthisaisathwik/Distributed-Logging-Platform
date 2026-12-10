package com.example.client_onboarding.scheduler;

import com.example.client_onboarding.repository.UserSubscriptionRepository;
import jakarta.transaction.Transactional;
import lombok.RequiredArgsConstructor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
@RequiredArgsConstructor
public class SubscriptionScheduler {

    private final UserSubscriptionRepository repository;

    @Scheduled(cron = "0 0 * * * *")
    @Transactional
    public void processSubscriptions() {


    }
}