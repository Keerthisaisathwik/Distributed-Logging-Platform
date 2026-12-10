package com.example.client_onboarding.security;

import tools.jackson.databind.ObjectMapper;
import com.example.client_onboarding.dto.LoginResponseDto;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.security.oauth2.client.authentication.OAuth2AuthenticationToken;
import org.springframework.security.oauth2.core.user.OAuth2User;
import org.springframework.security.web.authentication.AuthenticationSuccessHandler;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
@RequiredArgsConstructor
public class OAuth2SuccessHandler implements AuthenticationSuccessHandler {

    private final AuthService authService;

    private final ObjectMapper objectMapper;

    @Value("${frontend.url}")
    private String frontendUrl;

    @Override
    public void onAuthenticationSuccess(HttpServletRequest request, HttpServletResponse response, Authentication authentication) throws IOException, ServletException {
        if(!(authentication instanceof OAuth2AuthenticationToken token)){
            throw new IllegalStateException("Expected OAuth2AuthenticationToken with OAuth2User principal");
        }
        OAuth2User oAuth2User = token.getPrincipal();
        String registrationId = token.getAuthorizedClientRegistrationId();
        ResponseEntity<LoginResponseDto> loginResponse = authService.handleOAuth2LoginRequest(oAuth2User, registrationId);
        LoginResponseDto body = loginResponse.getBody();
        if (body == null) {
            throw new IllegalStateException("OAuth2 login response body is missing");
        }
        String authCode = authService.storeLoginResponse(body);

        String redirectUrl = frontendUrl + "/auth/login?authcode=" + authCode;
        //response.setStatus(HttpServletResponse.SC_FOUND); Automatically happens so not needed. Redundant code removed.
        response.sendRedirect(redirectUrl);

    }
}