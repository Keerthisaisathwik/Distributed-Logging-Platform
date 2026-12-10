package com.example.client_onboarding.controller;

import com.example.client_onboarding.exception.GenericIOException;
import tools.jackson.core.JacksonException;
import com.example.client_onboarding.dto.*;
import com.example.client_onboarding.entity.User;
import com.example.client_onboarding.exception.EmailVerificationException;
import com.example.client_onboarding.exception.GenericException;
import com.example.client_onboarding.security.AuthService;
import com.example.client_onboarding.security.JwtHelper;
import com.example.client_onboarding.service.UserService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/auth")
@RequiredArgsConstructor
public class AuthController {

    private final AuthService authService;

    private final JwtHelper jwtHelper;

    private final UserService userService;

    private final PasswordEncoder passwordEncoder;

    @PostMapping("/login")
    public ResponseEntity<APISuccessResponse<LoginResponseDto>> login(@RequestBody LoginRequestDto loginRequestDto) throws EmailVerificationException {
        return new ResponseEntity<>(APISuccessResponse.<LoginResponseDto>builder().data(authService.login(loginRequestDto)).build(), HttpStatus.OK);
    }

    @PostMapping("/signup")
    public ResponseEntity<APISuccessResponse> signup(@RequestBody SignUpRequestDto signUpRequestDto) throws GenericException {
        authService.signup(signUpRequestDto);
        return new ResponseEntity<>(APISuccessResponse.builder().data(null).build(), HttpStatus.CREATED);
    }

    @GetMapping("/login-by-code")
    public ResponseEntity<APISuccessResponse<LoginResponseDto>> loginByAuthCode(@RequestParam String authcode) throws GenericException {
        try {
            LoginResponseDto loginResponse = authService.consumeLoginResponse(authcode);

            if (loginResponse == null) {
                throw new GenericException("Invalid or expired auth code");
            }

            return new ResponseEntity<>(
                    APISuccessResponse.<LoginResponseDto>builder()
                            .data(loginResponse)
                            .build(),
                    HttpStatus.OK
            );
        } catch (JacksonException e) {
            throw new GenericException("Server error while processing login");
        }
    }

    @PostMapping("/verify-email")
    public ResponseEntity<APISuccessResponse> verifyEmail(@RequestBody VerifyEmailDTO verifyEmailDTO) throws EmailVerificationException, GenericIOException {
        String emailString = jwtHelper.extractEmail(verifyEmailDTO.getVerificationToken());
        User user = userService.findByEmail(emailString).orElseThrow(() -> new GenericIOException("User not found"));
        if (user == null || user.getVerificationToken() == null) {
            throw new EmailVerificationException("Token Expired!");
        }

        if (!jwtHelper.validateToken(verifyEmailDTO.getVerificationToken()) || !user.getVerificationToken().equals(verifyEmailDTO.getVerificationToken())) {
            throw new EmailVerificationException("Token Expired!");
        }
        user.setVerificationToken(null);
        user.setIsVerified(true);
        user.setPassword(passwordEncoder.encode(verifyEmailDTO.getPassword()));
        userService.save(user);

        return new ResponseEntity<>(APISuccessResponse.builder().data(null).build(), HttpStatus.OK);
    }

    @GetMapping("/account-recovery/{email}")
    public ResponseEntity<APISuccessResponse> accountRecovery(@PathVariable("email") String email) throws EmailVerificationException {
        authService.accountRecovery(email);
        return new ResponseEntity<>(APISuccessResponse.builder().data(null).build(), HttpStatus.OK);
    }
}