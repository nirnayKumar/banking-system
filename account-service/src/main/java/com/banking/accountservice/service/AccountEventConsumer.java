package com.banking.accountservice.service;

import java.math.BigDecimal;
import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service 
@Slf4j 
@RequiredArgsConstructor 
public class AccountEventConsumer {
    
    private final AccountService accountService;

    @KafkaListener(topics = "transaction.completed") 
    public void consumeTransactionCompleted(
        @Payload Map<String,Object> payload
    ){
        try {
            String receiverAccountNumber = (String) payload.get("receiverAccountNumber");
            BigDecimal amount = new BigDecimal(payload.get("amount").toString());

            log.info("Crediting account: {} amount: {}",receiverAccountNumber,amount);
            accountService.creditBalance(receiverAccountNumber, amount);
        } catch (Exception e) {
            log.error("Error crediting account: {}",e.getMessage());
        }
    }

    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetedted(@Payload Map<String,Object> payload){
        try {
            String accountNumber = payload.get("accountNumber").toString();
            
            log.info("Fraud detected - blocking account: {}",accountNumber);
            accountService.blockAccount(accountNumber);

        } catch (Exception e) {
            log.info("Error blocking account: {}",e.getMessage());
        }
    }
}
