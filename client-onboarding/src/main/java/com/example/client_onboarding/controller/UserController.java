package com.example.client_onboarding.controller;

import com.example.client_onboarding.entity.User;
import com.example.client_onboarding.dto.*;
import com.example.client_onboarding.entity.*;
import com.example.client_onboarding.exception.GenericException;
import com.example.client_onboarding.service.*;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/user")
@RequiredArgsConstructor
public class UserController {

    private final UserService userService;

    @GetMapping("/user-details")
    public ResponseEntity<APISuccessResponse<UserDetailsDto>> getUserDetails(@RequestHeader(HttpHeaders.AUTHORIZATION) String authorizationHeader) throws GenericException {
        String token = authorizationHeader.substring(7);
        User user = userService.findUserByToken(token);
        UserDetailsDto userDetailsDto = userService.getUserDetails(user);
        return new ResponseEntity<>(APISuccessResponse.<UserDetailsDto>builder().data(userDetailsDto).build(), HttpStatus.OK);
    }

    @PatchMapping("/user-details")
    public ResponseEntity<APISuccessResponse<?>> updateUserDetails(@RequestBody UpdateUserDetailsDto updateUserDetailsDto, @RequestHeader(HttpHeaders.AUTHORIZATION) String authorizationHeader) throws GenericException{
        String token = authorizationHeader.substring(7);
        User user = userService.findUserByToken(token);
        userService.updateUserDetails(updateUserDetailsDto, user);
        return new ResponseEntity<>(APISuccessResponse.builder().data(null).build(), HttpStatus.OK);
    }
}