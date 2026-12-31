package com.banking.transactionservice.service;

import java.math.BigDecimal;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import com.banking.transactionservice.client.AccountServiceClient;
import com.banking.transactionservice.dto.OtpGeneratedEvent;
import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.entity.enums.TransactionStatus;
import com.banking.transactionservice.repository.TransactionRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@RequiredArgsConstructor
@Slf4j
public class TransactionEventConsumer {
    private final TransactionService transactionService;
    private final AccountServiceClient accountServiceClient;
    private final SecureRandom random = new SecureRandom();
    private final TransactionRepository transactionRepo;
    private final RedisTemplate<String, String> redisTemplate;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${otp-expiry-minutes}")
    private long otpExpiryMinutes;

    private static String TRANSACTION_OTP_GENERATED_TOPIC = "transaction.otp.generated";

    @KafkaListener(topics = "verification.required")
    public void consumeVerificationRequired(@Payload Map<String, Object> payload) {
        log.info("Received verification required event");

        try {
            String transactionId = payload.get("transactionId").toString();
            String accountNumber = payload.get("senderAccountNumber").toString();
            String reason = payload.get("reason").toString();
            BigDecimal amount = new BigDecimal(payload.get("amount").toString());

            Transaction transaction = transactionRepo.findById(transactionId)
                    .orElseThrow(() -> new RuntimeException(
                            "Transaction not found" + transactionId));

            if (transaction.getStatus() != TransactionStatus.PROCESSING) {
                log.info("Transaction {} not PROCESSING - skipping", transactionId);
                return;
            }

            String otp = String.format("%06d", random.nextInt(1_000_000));
            String otpKey = "verification:otp" + transactionId;

            redisTemplate.opsForValue().set(otpKey, otp, Duration.ofMinutes(otpExpiryMinutes));

            transaction.setStatus(TransactionStatus.PENDING_VERIFICATION);
            transactionRepo.save(transaction);

            log.info("OTP generated for transaction: {} expires in {} mind", transactionId, otpExpiryMinutes);
            
            OtpGeneratedEvent otpEvent = new OtpGeneratedEvent(
                transactionId,
                accountNumber,
                reason,
                otp,
                amount
            );

            kafkaTemplate.send(TRANSACTION_OTP_GENERATED_TOPIC, transactionId, otpEvent);
        } catch (Exception e) {
            log.error("Error handling verification required: {}", e.getMessage());
        }
    }
    
    @KafkaListener(topics = "fraud.check.clean")
    public void consumeFraudCheckCleanResult(@Payload Map<String, Object> payload) {
        try {
            String transactionId = payload.get("transactionId").toString();
            transactionService.processCleanResult(transactionId);
        } catch (Exception e) {
            log.error("Error processing fraud check result: {}", e.getMessage());
        }
    }
}
