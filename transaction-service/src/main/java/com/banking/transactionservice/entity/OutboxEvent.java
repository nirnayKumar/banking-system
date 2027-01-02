package com.banking.transactionservice.entity;

import java.time.LocalDateTime;

import org.hibernate.annotations.CreationTimestamp;

import com.banking.transactionservice.entity.enums.OutboxEventType;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "outbox_events", indexes = {
        @Index(columnList = "aggregateId"),
        @Index(columnList = "createdAt")
})
@Data
@NoArgsConstructor
@AllArgsConstructor
/**
 * OutboxEvent
 */
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String id;

    @Column(nullable = false)
    private String aggregateType;
    @Column(nullable = false)
    private String aggregateId;

    @Column(nullable = false)
    private String type;
    @Column(nullable = false, columnDefinition = "JSON")
    private String payload;

    @CreationTimestamp
    @Column(nullable = false, updatable = false)
    private LocalDateTime createdAt;
}