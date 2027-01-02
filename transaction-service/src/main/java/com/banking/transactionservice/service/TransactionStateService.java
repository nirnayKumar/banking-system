package com.banking.transactionservice.service;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.banking.transactionservice.dto.TransactionRequest;
import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.entity.enums.OutboxEventType;
import com.banking.transactionservice.entity.enums.TransactionStatus;
import com.banking.transactionservice.entity.enums.TransactionType;
import com.banking.transactionservice.event.TransactionCompletedEvent;
import com.banking.transactionservice.event.TransactionInitiatedEvent;
import com.banking.transactionservice.repository.TransactionRepository;

import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class TransactionStateService {

    private final TransactionRepository transactionRepository;
    private final OutboxService outboxService;

    @Transactional
    public Transaction createProcessingTransaction(TransactionRequest request) {

        Transaction transaction = new Transaction();

        transaction.setAmount(request.getAmount());
        transaction.setSenderAccountNumber(request.getSenderAccountNumber());
        transaction.setReceiverAccountNumber(request.getReceiverAccountNumber());
        transaction.setStatus(TransactionStatus.PROCESSING);
        transaction.setType(TransactionType.TRANSFER);
        transaction.setDescription(request.getDescription());
        transaction.setReferenceNumber(UUID.randomUUID().toString());

        Transaction saved = transactionRepository.save(transaction);

        TransactionInitiatedEvent event = new TransactionInitiatedEvent(
                saved.getId(),
                saved.getAmount(),
                saved.getSenderAccountNumber(),
                saved.getReceiverAccountNumber(),
                saved.getDescription());

        outboxService.saveEvent(
                "transaction",
                saved.getId(),
                OutboxEventType.TRANSACTION_INITIATED,
                event);

        return saved;
    }

    @Transactional
    public Transaction completeTransaction(String transactionId) {

        Transaction transaction = getTransaction(transactionId);

        if (transaction.getStatus() != TransactionStatus.PROCESSING) {
            return transaction;
        }

        transaction.setStatus(TransactionStatus.COMPLETED);
        transaction.setCompletedAt(LocalDateTime.now());

        Transaction saved = transactionRepository.save(transaction);

        TransactionCompletedEvent event = new TransactionCompletedEvent(
                saved.getId(),
                saved.getSenderAccountNumber(),
                saved.getReceiverAccountNumber(),
                saved.getAmount(),
                saved.getDescription());

        outboxService.saveEvent(
                "transaction",
                saved.getId(),
                OutboxEventType.TRANSACTION_COMPLETED,
                event);

        return saved;
    }

    @Transactional
    public Transaction recordCompensation(
            String transactionId,
            String reason,
            boolean fraudDetected) {

        Transaction transaction = getTransaction(transactionId);

        if (transaction.getStatus() != TransactionStatus.PROCESSING) {
            return transaction;
        }

        transaction.setStatus(TransactionStatus.FLAGGED);
        transaction.setFailureReason(
                reason + ", amount refunded at " + LocalDateTime.now());

        Transaction saved = transactionRepository.save(transaction);

        if (fraudDetected) {
            Map<String, Object> fraudEvent = Map.of(
                    "transactionId", saved.getId(),
                    "accountNumber", saved.getSenderAccountNumber(),
                    "reason", reason);

            outboxService.saveEvent(
                    "transaction",
                    saved.getId(),
                    OutboxEventType.FRAUD_DETECTED,
                    fraudEvent);
        }

        Map<String, Object> refundEvent = Map.of(
                "transactionId", saved.getId(),
                "amount", saved.getAmount(),
                "accountNumber", saved.getSenderAccountNumber(),
                "reason", saved.getFailureReason());

        outboxService.saveEvent(
                "transaction",
                saved.getId(),
                OutboxEventType.TRANSACTION_REFUNDED,
                refundEvent);

        return saved;
    }

    private Transaction getTransaction(String transactionId) {
        return transactionRepository.findById(transactionId)
                .orElseThrow(() -> new RuntimeException("Transaction not found: " + transactionId));
    }
}