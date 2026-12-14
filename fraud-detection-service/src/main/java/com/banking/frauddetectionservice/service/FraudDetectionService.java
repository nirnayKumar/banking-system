package com.banking.frauddetectionservice.service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import com.banking.frauddetectionservice.client.AccountServiceClient;
import com.banking.frauddetectionservice.model.FraudCheckResult;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@RequiredArgsConstructor
@Slf4j
public class FraudDetectionService {

    private final AccountServiceClient accountServiceClient;

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisTemplate<String, String> redisTemplate;

    private static final String VERIFICATION_REQUIRED_TOPIC = "verification.required";
    private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC = "fraud.check.clean";

    @Value("${fraud.max-transaction-per-minute}")
    private int maxTransactionPerMinute;
    @Value("${fraud.max-above-average-multiplier}")
    private int maxAboveAverageMultiplier;
    @Value("${fraud.max-balance-percentage}")
    private double maxBalancePercentage;

    public void checkTransaction(
            Map<String, Object> payload) {
        String transactionId = payload.get("transactionId").toString();
        String senderAccountNumber = payload.get("senderAccountNumber").toString();
        String receiverAccountNumber = payload.get("receiverAccountNumber").toString();
        BigDecimal amount = new BigDecimal(payload.get("amount").toString());
        String description = payload.get("description").toString();

        BigDecimal senderBalance = accountServiceClient.getBalance(senderAccountNumber);

        log.info("Checking transaction: {} account : {} amount: {} balance: {}", transactionId, senderAccountNumber,
                amount, senderBalance);

        FraudCheckResult result = performFraudChecks(senderAccountNumber, amount, senderBalance);

        if (result.isFraud()) {
            log.info("Suspicious activity detected: {}" +
                    "reason: {} - requesting OTP verification",
                    senderAccountNumber, result.getReason());

            Map<String, Object> verificationEvent = new HashMap<>();
            verificationEvent.put("transactionId", transactionId);
            verificationEvent.put("senderAccountNumber", senderAccountNumber);
            verificationEvent.put("amount", amount);
            verificationEvent.put("isFraud", result.isFraud());
            verificationEvent.put("reason", result.getReason());

            kafkaTemplate.send(VERIFICATION_REQUIRED_TOPIC, transactionId, verificationEvent);

        } else {

            log.info("Transaction clean: {}", transactionId);

            Map<String, Object> transactionCleanEvent = new HashMap<>();
            transactionCleanEvent.put("transactionId", transactionId);
            transactionCleanEvent.put("senderAccountNumber", senderAccountNumber);
            transactionCleanEvent.put("amount", amount);
            transactionCleanEvent.put("isFraud", result.isFraud());
            transactionCleanEvent.put("reason", result.getReason());

            kafkaTemplate.send(FRAUD_CHECK_CLEAN_RESULT_TOPIC, transactionId, transactionCleanEvent);
        }

    }

    private FraudCheckResult performFraudChecks(String accountNumber, BigDecimal amount, BigDecimal balance) {

        if (isVelocityExceeded(accountNumber)) {
            return new FraudCheckResult(true,
                    "Too many transactions in 60 seconds - Velocity time exceeded");
        }
        if (isAmountAboveAverageThreshold(accountNumber, amount)) {
            return new FraudCheckResult(true,
                    "Unusual transaction amount - exceeds 3x your average");
        }
        if (balance.compareTo(BigDecimal.ZERO) > 0 && isAmountAboveBalanceThreshold(balance, amount)) {
            return new FraudCheckResult(true,
                    "Unusual transaction amount - exceeds 90 % of your total balance");
        }

        return new FraudCheckResult(true, null);
    }

    private boolean isVelocityExceeded(String accountNumber) {
        String key = "fraud:velocity" + accountNumber;
        Long count = redisTemplate.opsForValue().increment(key);

        if (count != null && count == 1) {
            redisTemplate.expire(key, Duration.ofSeconds(60));
        }

        log.info("Velocity check - account: {} count: {}/{}", accountNumber, count, maxTransactionPerMinute);

        return count != null && count > maxTransactionPerMinute;
    }

    private boolean isAmountAboveAverageThreshold(String accountNumber, BigDecimal amount) {
        String avgKey = "fraud:avg_amount" + accountNumber;
        String avgStr = redisTemplate.opsForValue().get(avgKey);

        if (avgStr == null) {
            redisTemplate.opsForValue().set(avgKey, amount.toString());
            return false;
        }

        BigDecimal avgAmount = new BigDecimal(avgStr);
        BigDecimal threshold = avgAmount.multiply(
                BigDecimal.valueOf(maxAboveAverageMultiplier));

        BigDecimal newAvg = avgAmount.add(amount)
                .divide(BigDecimal.valueOf(2), 2, RoundingMode.HALF_UP);

        redisTemplate.opsForValue().set(avgKey, newAvg.toString());
        boolean isAboveAverage = amount.compareTo(threshold) > 0;

        log.info("Amount check - amount: {} threshold: {} suspicious: {}",
                amount, threshold, isAboveAverage);

        return isAboveAverage;
    }

    private boolean isAmountAboveBalanceThreshold(BigDecimal balance, BigDecimal amount) {
        BigDecimal maxAllowedAmount = balance.multiply(
                BigDecimal.valueOf(maxBalancePercentage));

        return amount.compareTo(maxAllowedAmount) > 0;
    }

}
