package com.example.client_onboarding.dto;

import lombok.*;

@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
@Builder
@ToString
public class UpdateUserDetailsDto {
    String title;
    String firstName;
    String lastName;
    String phoneNumber;
    String email;
}