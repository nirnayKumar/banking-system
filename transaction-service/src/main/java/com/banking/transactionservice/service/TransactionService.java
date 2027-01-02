package com.banking.transactionservice.service;

import java.util.List;
import java.util.stream.Collectors;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.banking.transactionservice.client.AccountServiceClient;
import com.banking.transactionservice.dto.TransactionRequest;
import com.banking.transactionservice.dto.TransactionResponse;
import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.entity.enums.TransactionStatus;
import com.banking.transactionservice.repository.TransactionRepository;

import jakarta.transaction.Transactional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionService {

    private final TransactionStateService transactionStateService;

    private final TransactionRepository transactionRepository;
    private final AccountServiceClient accountServiceClient;

    private final RedisTemplate<String, String> redisTemplate;

    public TransactionResponse transfer(TransactionRequest request) {

        log.info("Transfer {} -> {} amount: {}",
                request.getSenderAccountNumber(),
                request.getReceiverAccountNumber(),
                request.getAmount());

        // Remote account-service operation
        accountServiceClient.deductBalance(
                request.getSenderAccountNumber(),
                request.getAmount());

        // Local DB transaction + outbox insertion
        Transaction transaction = transactionStateService.createProcessingTransaction(request);

        return mapToResponse(transaction);
    }

    private TransactionResponse mapToResponse(Transaction transaction) {
        TransactionResponse response = new TransactionResponse();
        response.setId(transaction.getId());
        response.setAmount(transaction.getAmount());
        response.setSenderAccountNumber(transaction.getSenderAccountNumber());
        response.setReceiverAccountNumber(transaction.getReceiverAccountNumber());
        response.setStatus(transaction.getStatus());
        response.setType(transaction.getType());
        response.setReferenceNumber(transaction.getReferenceNumber());
        response.setDescription(transaction.getDescription());
        response.setFailureReason(transaction.getFailureReason());
        response.setCreatedAt(transaction.getCreatedAt());
        response.setCompletedAt(transaction.getCompletedAt());

        return response;
    }

    public TransactionResponse getTransaction(String transactionId) {
        Transaction transaction = transactionRepository.findById(transactionId)
                .orElseThrow(() -> new RuntimeException("Transaction not found: " + transactionId));
        return mapToResponse(transaction);
    }

    public List<TransactionResponse> getTransactionHistory(String accountNumber) {
        return transactionRepository
                .findBySenderAccountNumberOrReceiverAccountNumberOrderByCreatedAtDesc(accountNumber, accountNumber)
                .stream()
                .map(this::mapToResponse)
                .toList();
    }

    public TransactionResponse verifyOtp(String transactionId, String otp) {

        log.info("OTP verification for transaction: {}", transactionId);

        Transaction transaction = transactionRepository.findById(transactionId)
                .orElseThrow(() -> new RuntimeException("Transaction not found: " + transactionId));

        if (transaction.getStatus() != TransactionStatus.PROCESSING) {
            throw new IllegalStateException("Transaction is not PROCESSING");
        }

        String otpKey = "verification:otp" + transactionId;
        String storedOtp = redisTemplate.opsForValue().get(otpKey);

        if (storedOtp == null) {

            String reason = "OTP expired - transaction cancelled and amount refunded";

            accountServiceClient.creditBalance(
                    transaction.getSenderAccountNumber(),
                    transaction.getAmount());

            Transaction updated = transactionStateService.recordCompensation(
                    transactionId, reason, false);

            return mapToResponse(updated);
        }

        if (!storedOtp.equals(otp)) {

            String reason = "Wrong OTP entered - transaction cancelled";

            accountServiceClient.creditBalance(
                    transaction.getSenderAccountNumber(),
                    transaction.getAmount());

            Transaction updated = transactionStateService.recordCompensation(
                    transactionId, reason, true);

            redisTemplate.delete(otpKey);

            return mapToResponse(updated);
        }

        accountServiceClient.creditBalance(transaction.getReceiverAccountNumber(), transaction.getAmount());
        Transaction updated = transactionStateService.completeTransaction(transactionId);

        redisTemplate.delete(otpKey);

        return mapToResponse(updated);
    }

    public void processCleanResult(String transactionId) {
        Transaction transaction = transactionRepository.findById(transactionId)
        .orElseThrow(() -> new RuntimeException("transaction not found")); 
        
        accountServiceClient.creditBalance(transaction.getReceiverAccountNumber(), transaction.getAmount());
        transactionStateService.completeTransaction(transactionId);
    }
}
