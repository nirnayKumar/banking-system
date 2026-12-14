package com.banking.paymentservice.entity;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import org.hibernate.annotations.CreationTimestamp;

import com.banking.paymentservice.entity.enums.PaymentProvider;
import com.banking.paymentservice.entity.enums.PaymentStatus;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.validation.constraints.Positive;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Payment
 */
@Entity 
@Table(name = "payments")
@Data 
@AllArgsConstructor 
@NoArgsConstructor 
public class Payment {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String id;

    @Column(nullable = false)
    private String accountNumber;
    
    private String providerPaymentId;
    private String providerOrderId;
    
    @Column(nullable = false)
    private String currency;
    @Column(nullable = false,precision = 15,scale = 2)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    private PaymentStatus status;
    @Enumerated(EnumType.STRING)
    private PaymentProvider provider;
    
    private String description;
    private String failureReason;

    @CreationTimestamp 
    private LocalDateTime createdAt;
    @CreationTimestamp 
    private LocalDateTime updatedAt;
    
}