package com.banking.transactionservice.dto;

import java.math.BigDecimal;

public record OtpGeneratedEvent(
    String transactionId,
    String accountNumber,
    String contact,
    String reason,
    BigDecimal amount
) {}
