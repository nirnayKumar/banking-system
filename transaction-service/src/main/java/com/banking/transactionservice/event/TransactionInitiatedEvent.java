package com.banking.transactionservice.event;

import java.math.BigDecimal;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data 
@NoArgsConstructor 
@AllArgsConstructor 
public class TransactionInitiatedEvent {
    
    private String transactionId;
    private BigDecimal amount;
    private String senderAccountNumber;
    private String receiverAccountNumber;
    private String description;
    
}
