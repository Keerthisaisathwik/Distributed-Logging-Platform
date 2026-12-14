package com.example.client_onboarding.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Getter
@Setter
@Component
@ConfigurationProperties(prefix = "app.limits")
public class AppLimitsProperties {

    private int maxApiKeysPerEnvironment;
    private int defaultApiKeyValidityDays;
    private int maxApiKeyValidityDays;
}
