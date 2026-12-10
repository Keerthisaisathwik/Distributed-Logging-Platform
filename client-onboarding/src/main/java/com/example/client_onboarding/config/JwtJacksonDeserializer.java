package com.example.client_onboarding.config;

import io.jsonwebtoken.io.AbstractDeserializer;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.io.Reader;
import java.util.Map;

@Component
@RequiredArgsConstructor
public class JwtJacksonDeserializer extends AbstractDeserializer<Map<String, ?>> {

    private final ObjectMapper objectMapper;

    @Override
    @SuppressWarnings("unchecked")
    protected Map<String, ?> doDeserialize(Reader reader) throws Exception {
        return objectMapper.readValue(reader, Map.class);
    }
}