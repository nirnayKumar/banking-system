package com.banking.paymentservice.gateway;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import com.banking.paymentservice.dto.PaymentOrder;
import com.banking.paymentservice.entity.enums.PaymentProvider;

import lombok.extern.slf4j.Slf4j;

@Component 
@ConditionalOnProperty(
    name = "payment.provider",
    havingValue = "mock"
)
@Slf4j 
public class MockGateway implements PaymentGateway {
    
    private String keyId ="mock_key";

    @Override
    public String getProviderKeyId(){
        return keyId;
    }
    @Override
    public PaymentProvider getProvider(){
        return PaymentProvider.MOCK;
    }

    @Override
    public PaymentOrder createPaymentOrder(BigDecimal amount, String currency, String receipt){
        String mockId = "mock"+UUID.randomUUID();

        PaymentOrder order = new PaymentOrder();
        order.setProvider(PaymentProvider.MOCK);
        order.setOrderId(mockId);
        order.setOrderKey(keyId);

        log.info("Mock order created: {} ", mockId);

        return order;
    }

    
    @Override
    public Map<String, Object> handlePaymentSuccess(Map<String, Object> request){
        Map<String,Object> map = new HashMap<>();
        map.put("order_id", request.get("order_id"));
        map.put("payment_id", request.get("id"));
        return map;
    }
    
    @Override
    public Map<String, Object> handlePaymentFailed(Map<String, Object> request){
        Map<String,Object> map = new HashMap<>();
        map.put("order_id", request.get("order_id"));
        return map;
    }

}
