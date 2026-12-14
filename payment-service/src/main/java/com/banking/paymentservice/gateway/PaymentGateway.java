package com.banking.paymentservice.gateway;

import java.math.BigDecimal;
import java.util.Map;

import com.banking.paymentservice.dto.PaymentOrder;
import com.banking.paymentservice.entity.enums.PaymentProvider;

public interface PaymentGateway {
    String getProviderKeyId();    
    PaymentProvider getProvider();    
    PaymentOrder createPaymentOrder(BigDecimal amount,String currency, String receipt);
    Map<String, Object> handlePaymentSuccess(Map<String, Object> request);
    Map<String, Object> handlePaymentFailed(Map<String, Object> request);
}
