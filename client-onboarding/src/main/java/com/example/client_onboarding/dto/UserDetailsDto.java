package com.example.client_onboarding.dto;

import com.example.client_onboarding.enums.Title;
import lombok.*;

@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
@Builder
@ToString
public class UserDetailsDto {
    Title title;
    String firstName;
    String lastName;
    String phoneNumber;
    String email;
}