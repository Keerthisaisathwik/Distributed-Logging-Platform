package com.example.client_onboarding.security;

import com.example.client_onboarding.enums.Title;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import com.example.client_onboarding.config.AppCofig;
import com.example.client_onboarding.dto.LoginRequestDto;
import com.example.client_onboarding.dto.LoginResponseDto;
import com.example.client_onboarding.dto.SignUpRequestDto;
import com.example.client_onboarding.entity.User;
import com.example.client_onboarding.enums.AuthProviderType;
import com.example.client_onboarding.enums.UserRole;
import com.example.client_onboarding.exception.EmailVerificationException;
import com.example.client_onboarding.exception.GenericException;
import com.example.client_onboarding.repository.UserRepository;
import com.example.client_onboarding.service.EmailService;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.oauth2.core.user.OAuth2User;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.security.SecureRandom;
import java.time.Duration;
import java.util.random.RandomGenerator;

@Service
@RequiredArgsConstructor
public class AuthService {

    private final AuthenticationManager authenticationManager;

    private final UserRepository userRepository;

    private final JwtHelper jwtHelper;

    private final AppCofig appCofig;

    private final RedisTemplate<String, String> redisTemplate;

    private final ObjectMapper objectMapper;

    private static final int TTL_SECONDS = 300; // 5 min

    private final EmailService emailService;

    public LoginResponseDto login(LoginRequestDto loginRequestDto) throws EmailVerificationException {
        Authentication authentication = authenticationManager.authenticate(new UsernamePasswordAuthenticationToken(loginRequestDto.getUsername(), loginRequestDto.getPassword()));
        if (!(authentication.getPrincipal() instanceof User user)) { //Java 16
            throw new IllegalStateException("Unexpected authentication principal");
        }
        //User user = (User) authentication.getPrincipal();
        if (!user.getIsVerified()) {
            user.setVerificationToken(generateCode());
            userRepository.save(user);
            emailService.sendVerificationEmail(user.getEmail(), user.getVerificationToken());
            throw new EmailVerificationException("Verification email resent. Please check your inbox.");
        }
        String token = jwtHelper.generateAccessToken(user);
        return new LoginResponseDto(token, user.getId(), user.getRole(), user.getFirstName());
    }

    public void signup(SignUpRequestDto signUpRequestDto) throws GenericException {
        User user = userRepository.findByEmail(signUpRequestDto.getEmail()).orElse(null);
        if (user != null && user.getIsVerified()) {
            throw new GenericException("Email already exists");
        } else if(user != null) {
            user.setVerificationToken(jwtHelper.generateEmailToken(signUpRequestDto.getEmail()));
            emailService.sendVerificationEmail(user.getEmail(), user.getVerificationToken());
            return;
        }
        user = userRepository.save(User.builder()
                .email(signUpRequestDto.getEmail())
                .password(null)
                .role(UserRole.USER)
                .providerType(AuthProviderType.EMAIL)
                .title(Title.valueOf(signUpRequestDto.getTitle()))
                .firstName(signUpRequestDto.getFirstName())
                .lastName(signUpRequestDto.getLastName())
                .phoneNumber(signUpRequestDto.getPhoneNumber())
                .build()
        );
        user.setVerificationToken(jwtHelper.generateEmailToken(signUpRequestDto.getEmail()));
        userRepository.save(user);
        emailService.sendVerificationEmail(user.getEmail(), user.getVerificationToken());
    }

    // Generate 6-digit numeric code
    public String generateCode() {
        SecureRandom random = new SecureRandom();
        int number = random.nextInt(1_000_000);
        return String.format("%06d", number);
    }

    // Store auth code and loginResponse in Redis
    public String storeLoginResponse(LoginResponseDto loginResponse) throws JacksonException {
        String code = generateCode();
        String key = "authcode:" + code;

        // Serialize loginResponse to JSON and store in Redis
        String value = objectMapper.writeValueAsString(loginResponse);
        redisTemplate.opsForValue().set(key, value, Duration.ofSeconds(TTL_SECONDS));
        return code;
    }

    // Verify auth code and return LoginResponseDto
    public LoginResponseDto consumeLoginResponse(String code) throws JacksonException {
        String key = "authcode:" + code;
        String value = redisTemplate.opsForValue().get(key);
        if (value == null) {
            return null; // invalid or expired
        }
        // Delete after retrieving (one-time use)
        redisTemplate.delete(key);
        return objectMapper.readValue(value, LoginResponseDto.class);
    }

    @Transactional
    public ResponseEntity<LoginResponseDto> handleOAuth2LoginRequest(OAuth2User oAuth2User, String registrationId) {
        AuthProviderType providerType = appCofig.getProviderTypeFromRegistrationId(registrationId);
        String providerId = appCofig.determineProviderIdOAuth2User(oAuth2User, registrationId);
        User user = userRepository.findByProviderTypeAndProviderId(providerType, providerId);
        String email = oAuth2User.getAttribute("email");
        User emailUser = userRepository.findByEmail(email).orElse(null);
        String name = oAuth2User.getAttribute("name");
        if (user == null && emailUser == null) {
            user = userRepository.save(User.builder()
                    .email(oAuth2User.getAttribute("email"))
                    .providerType(providerType)
                    .firstName(oAuth2User.getAttribute("given_name"))
                    .lastName(oAuth2User.getAttribute("family_name"))
                    .email(oAuth2User.getAttribute("email"))
                    .role(UserRole.USER)
                    .isVerified(true)
                    .title(Title.NA)
                    .build()
            );
        } else if (user == null && emailUser != null) {
            throw new IllegalArgumentException("User already exists with that email");
        }
        String token = jwtHelper.generateAccessToken(user);
        LoginResponseDto loginResponseDto = new LoginResponseDto(token, user.getId(),
                user.getRole(),
                name != null ? name : email.substring(0, email.length() > 15 ? email.length() - 10 :
                        email.length()));
        return ResponseEntity.ok(loginResponseDto);
    }

    public void accountRecovery(String email) throws EmailVerificationException{
        User user = userRepository.findByEmail(email).orElse(null);
        if(user == null)
            throw new EmailVerificationException("Email does not exist" + email);
        user.setVerificationToken(jwtHelper.generateEmailToken(email));
        userRepository.save(user);
        emailService.sendVerificationEmail(user.getEmail(), user.getVerificationToken());
    }
}