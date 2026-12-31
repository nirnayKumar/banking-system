package com.banking.paymentservice.dto;

import com.banking.paymentservice.entity.enums.PaymentProvider;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data 
@AllArgsConstructor 
@NoArgsConstructor 
public class PaymentOrder {
    PaymentProvider Provider;
    String OrderId;
    String OrderKey;
}
