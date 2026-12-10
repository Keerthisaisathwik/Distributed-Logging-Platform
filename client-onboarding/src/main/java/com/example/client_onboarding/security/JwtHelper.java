package com.example.client_onboarding.security;

import com.example.client_onboarding.config.JwtJacksonDeserializer;
import com.example.client_onboarding.config.JwtJacksonSerializer;
import com.example.client_onboarding.constants.Constants;
import com.example.client_onboarding.entity.User;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;

@Component
@RequiredArgsConstructor
public class JwtHelper {

    @Value("${jwt.secret}")
    private String jwtSecretKey;

    private final JwtJacksonSerializer jwtJacksonSerializer;
    private final JwtJacksonDeserializer jwtJacksonDeserializer;

    private SecretKey getSecretKey() {
        return Keys.hmacShaKeyFor(jwtSecretKey.getBytes(StandardCharsets.UTF_8));
    }

    public String generateAccessToken(User user) {
        return Jwts.builder()
                .json(jwtJacksonSerializer)
                .subject(user.getEmail())
                .claim("userId", user.getId().toString())
                .issuedAt(new Date())
                .expiration(new Date(System.currentTimeMillis() + Constants.JWT_TOKEN_VALIDITY * 60 * 1000))
                .signWith(getSecretKey())
                .compact();
    }

    public String generateEmailToken(String email) {
        return Jwts.builder()
                .json(jwtJacksonSerializer)
                .subject(email)
                .issuedAt(new Date())
                .expiration(new Date(System.currentTimeMillis() + Constants.JWT_EMAIL_TOKEN_VALIDITY * 60 * 1000))
                .signWith(getSecretKey())
                .compact();
    }

    public boolean validateToken(String token) {
        if (token == null || token.trim().isEmpty()) {
            return false;
        }

        try {
            return !isTokenExpired(token);
        } catch (Exception ex) {
            // log if needed
            return false;
        }
    }

    public String extractEmail(String token) {
        return Jwts.parser()
                .json(jwtJacksonDeserializer)
                .verifyWith(getSecretKey())
                .build()
                .parseSignedClaims(token)
                .getPayload()
                .getSubject();
    }

    private boolean isTokenExpired(String token) {
        return extractExpiration(token).before(new Date());
    }

    private Date extractExpiration(String token) {
        return Jwts.parser()
                .json(jwtJacksonDeserializer)
                .verifyWith(getSecretKey())
                .build()
                .parseSignedClaims(token)
                .getPayload()
                .getExpiration();
    }

    public String getEmailByToken(String token) {
        return Jwts.parser()
                .json(jwtJacksonDeserializer)
                .verifyWith(getSecretKey())
                .build()
                .parseSignedClaims(token)
                .getPayload()
                .getSubject();
    }
}