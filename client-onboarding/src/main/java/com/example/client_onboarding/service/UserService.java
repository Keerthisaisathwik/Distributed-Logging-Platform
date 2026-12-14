package com.example.client_onboarding.service;

import com.example.client_onboarding.dto.UpdateUserDetailsDto;
import com.example.client_onboarding.dto.UserDetailsDto;
import com.example.client_onboarding.enums.Title;
import com.example.client_onboarding.exception.GenericException;
import com.example.client_onboarding.security.JwtHelper;
import com.example.client_onboarding.entity.User;
import com.example.client_onboarding.repository.UserRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.Optional;

@Service
public class UserService {

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private JwtHelper jwtHelper;

    public User save(User user){
        return userRepository.save(user);
    }

    public User findUserByToken(String token){
        String email = jwtHelper.getEmailByToken(token);
        return userRepository.findByEmail(email).orElse(null);
    }

    public Optional<User> findByEmail(String email){
        return userRepository.findByEmail(email);
    }

    public boolean validateJwtToken(String token){
        return jwtHelper.validateToken(token);
    }

    public UserDetailsDto getUserDetails(User user) throws GenericException {
        UserDetailsDto userDetailsDto = UserDetailsDto.builder()
                .title(user.getTitle())
                .firstName(user.getFirstName())
                .lastName(user.getLastName())
                .phoneNumber(user.getPhoneNumber())
                .email(user.getEmail())
                .build();
        return userDetailsDto;
    }

    public void updateUserDetails(UpdateUserDetailsDto updateUserDetailsDto, User user) throws GenericException {
        user.setTitle(Title.valueOf(updateUserDetailsDto.getTitle()));
        user.setFirstName(updateUserDetailsDto.getFirstName());
        user.setLastName(updateUserDetailsDto.getLastName());
        if(updateUserDetailsDto.getPhoneNumber().length() != 10 || !updateUserDetailsDto.getPhoneNumber().matches("\\d+")){
            throw new GenericException("Please enter a valid 10-digit phone number");
        }
        user.setPhoneNumber(updateUserDetailsDto.getPhoneNumber());
        userRepository.save(user);
    }
}

