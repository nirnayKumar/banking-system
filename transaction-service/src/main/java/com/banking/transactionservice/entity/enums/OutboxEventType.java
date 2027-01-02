package com.banking.transactionservice.entity.enums;

public enum OutboxEventType {

    TRANSACTION_INITIATED("transaction.initiated"),
    TRANSACTION_COMPLETED("transaction.completed"),
    TRANSACTION_REFUNDED("transaction.refunded"),
    FRAUD_DETECTED("fraud.detected");

    private final String value;

    OutboxEventType(String value){
        this.value = value;
    }

    public String getValue(){
        return this.value;
    }

}
