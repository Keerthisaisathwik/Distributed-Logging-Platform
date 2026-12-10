package com.example.client_onboarding.config;

import io.jsonwebtoken.io.AbstractSerializer;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.io.OutputStream;
import java.util.Map;

@Component
@RequiredArgsConstructor
public class JwtJacksonSerializer extends AbstractSerializer<Map<String, ?>> {

    private final ObjectMapper objectMapper;

    @Override
    protected void doSerialize(Map<String, ?> claims, OutputStream outputStream)
            throws Exception {
        objectMapper.writeValue(outputStream, claims);
    }
}