package com.example.client_onboarding.entity;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;

import java.time.LocalDateTime;

@Entity
@Table(name = "ingestion_api_keys")
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class IngestionApiKey {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    // Public identifier used to find the key record
    @Column(nullable = false, unique = true)
    private String keyId;

    // Store the hash, never the original secret
    @Column(nullable = false)
    private String secretHash;

    //Key Name is like for example - Production Collector, Backup Collector, and Fluent Bit - Server 1.
    //OR since only 3 is key limit per environment: MainKey, BackupKey and MigrationKey.
    @Column(nullable = false)
    private String keyName;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "environment_id", nullable = false)
    private ClientEnvironment environment;

    private LocalDateTime expiresAt;

    private LocalDateTime revokedAt;

    @CreationTimestamp
    @Column(nullable = false, updatable = false)
    private LocalDateTime createdAt;

    private LocalDateTime lastUsedAt;
}
