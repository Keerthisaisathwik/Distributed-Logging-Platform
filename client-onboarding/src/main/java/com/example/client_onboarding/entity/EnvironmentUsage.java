package com.example.client_onboarding.entity;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;

import java.time.LocalDateTime;

@Entity
@Table(name = "environment_usage")
@Getter
@Setter
public class EnvironmentUsage {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @OneToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "environment_id", nullable = false, unique = true)
    private ClientEnvironment environment;

    @Column(nullable = false)
    private Long storageUsedBytes;

    private LocalDateTime lastUpdatedAt;
}