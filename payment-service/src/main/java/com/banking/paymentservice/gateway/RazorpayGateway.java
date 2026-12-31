package com.banking.paymentservice.gateway;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import com.banking.paymentservice.dto.PaymentOrder;
import com.banking.paymentservice.entity.enums.PaymentProvider;
import com.banking.paymentservice.exception.PaymentGatewayException;
import com.razorpay.Order;
import com.razorpay.RazorpayClient;
import com.razorpay.RazorpayException;

import lombok.extern.slf4j.Slf4j;

@Component 
@ConditionalOnProperty(
    name = "payment.provider",
    havingValue = "razorpay" 
) 
@Slf4j 
public class RazorpayGateway implements PaymentGateway {
    
    @Value("${razorpay.key-id}")
    private String keyId;
    @Value("${razorpay.key-secret}")
    private String keySecret;

    @Override
    public String getProviderKeyId(){
        return keyId;
    }

    @Override
    public PaymentProvider getProvider(){
        return PaymentProvider.RAZORPAY;
    };    
    
    @Override
    public PaymentOrder createPaymentOrder(BigDecimal amount,String currency, String receipt){
        try {
            
            RazorpayClient client = new RazorpayClient(keyId, keySecret);
            
            int convertedAmount = amount
            .multiply(BigDecimal.valueOf(100))
            .intValue();
            
            JSONObject orderRequest = new JSONObject();
            orderRequest.put("amount", convertedAmount);
            orderRequest.put("currrency", currency);
            orderRequest.put("receipt", receipt);
            
            Order razorpayOrder = client.orders.create(orderRequest);
            
            log.info("Razorpay order created: {} ", razorpayOrder.get("id").toString());
            
            PaymentOrder order = new PaymentOrder(PaymentProvider.RAZORPAY,razorpayOrder.get("id").toString(),keyId);
            
            return order;
        } catch (RazorpayException e) {
            log.error("Failed to create payment order with razorpay: {}", e.getMessage());
            throw new PaymentGatewayException("Failed to create payment order with razorpay", e);
        }
    };
    
    @Override
    public Map<String, Object> handlePaymentSuccess(Map<String, Object> request){
        return extractPaymentData(request);
    }
    
    @Override
    public Map<String, Object> handlePaymentFailed(Map<String, Object> request){
        Map<String,Object> map = new HashMap<>();
        map.put("order_id", request.get("order_id"));
        return map;
    }
    
    private Map<String, Object> extractPaymentData(Map<String, Object> payload) {
        Map<String, Object> entity = (Map<String, Object>) payload.get("payload");
        Map<String, Object> paymentWrapper = (Map<String, Object>) entity.get("payment");
        return (Map<String, Object>) paymentWrapper.get("entity");
    }
}
