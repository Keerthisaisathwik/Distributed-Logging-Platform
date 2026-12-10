package com.example.client_onboarding.dto;

import lombok.*;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class VerifyEmailDTO {

    private String verificationToken;
    private String password;
}