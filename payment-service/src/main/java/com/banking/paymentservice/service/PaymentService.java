package com.banking.paymentservice.service;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.banking.paymentservice.client.AccountServiceClient;
import com.banking.paymentservice.dto.CreatePaymentRequest;
import com.banking.paymentservice.dto.PaymentOrder;
import com.banking.paymentservice.dto.PaymentOrderResponse;
import com.banking.paymentservice.entity.Payment;
import com.banking.paymentservice.entity.enums.PaymentStatus;
import com.banking.paymentservice.gateway.PaymentGateway;
import com.banking.paymentservice.repository.PaymentRepository;
import com.razorpay.RazorpayException;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentService {

    private final PaymentRepository paymentRepository;
    private final AccountServiceClient accountServiceClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final PaymentGateway paymentGateway;

    private static final String PAYMENT_COMPLETED_TOPIC = "payment.completed";
    private static final String PAYMENT_FAILED_TOPIC = "payment.failed";

    public PaymentOrderResponse createPaymentOrder(CreatePaymentRequest request) throws RazorpayException {

        log.info("Creating payment order fro account: {} amount: {}",
                request.getAccountNumber(), request.getAmount());

        String receipt = "rcpt_" + System.currentTimeMillis() + UUID.randomUUID().toString()
                .replace("-", "").substring(0, 10);
        String currency = "USD/INR";
        PaymentOrder order= paymentGateway.createPaymentOrder(request.getAmount(), currency, receipt);

        Payment payment = new Payment();
        payment.setProvider(order.getProvider());
        payment.setProviderOrderId(order.getOrderId());
        payment.setAccountNumber(request.getAccountNumber());
        payment.setAmount(request.getAmount());
        payment.setCurrency(currency);
        payment.setStatus(PaymentStatus.CREATED);
        payment.setDescription(request.getDescription());

        Payment savedPayment = paymentRepository.save(payment);

        return mapToResponse(savedPayment);
    }

    private PaymentOrderResponse mapToResponse(Payment savdPayment) {

        PaymentOrderResponse payment = new PaymentOrderResponse();
        payment.setAmount(savdPayment.getAmount());
        payment.setPaymentId(savdPayment.getId());
        payment.setCurrency(savdPayment.getCurrency());
        payment.setStatus(savdPayment.getStatus());
        payment.setProviderOrderId(savdPayment.getProviderOrderId());
        payment.setProviderKeyId(paymentGateway.getProviderKeyId());

        return payment;
    }

    public void handleWebhook(Map<String, Object> payload) {
        log.info("Received Razorpay webhook: {}", payload.get("event"));

        String event = payload.get("event").toString();

        if ("payment.captured".equals(event)) {
            handlePaymentSuccess(payload);
        } else if ("payment.failed".equals(event)) {
            handlePaymentFailed(payload);
        }
    }

    public void handlePaymentSuccess(Map<String, Object> request) {
        try {
            Map<String, Object> paymentData = paymentGateway.handlePaymentSuccess(request);

            String orderId = paymentData.get("order_id").toString();
            String paymentId = paymentData.get("payment_id").toString();

            Payment payment = paymentRepository.findByProviderOrderId(orderId)
                    .orElseThrow(() -> new RuntimeException("Payment not found: " + orderId));
            if ( payment.getStatus() == PaymentStatus.COMPLETED) return;

            payment.setStatus(PaymentStatus.COMPLETED);
            payment.setProviderPaymentId(paymentId);
            paymentRepository.save(payment);

            accountServiceClient.creditBalance(payment.getAccountNumber(), payment.getAmount());

            Map<String, Object> event = new HashMap<>();
            event.put("paymentId", payment.getId());
            event.put("accountNumber", payment.getAccountNumber());
            event.put("amount", payment.getAmount());
            event.put("provider", payment.getProvider());
            event.put("providerPaymentId", payment.getProviderPaymentId());

            kafkaTemplate.send(PAYMENT_COMPLETED_TOPIC, payment.getId(), event);
            log.info("Paymnet completed: {}", payment.getId());

        } catch (Exception e) {
            log.error("Error handling payment success: {]", e.getMessage());
        }
    }

    private void handlePaymentFailed(Map<String, Object> request) {
        try {
            Map<String,Object> payload = paymentGateway.handlePaymentFailed(request);
            String orderId = payload.get("order_id").toString();

            Payment payment = paymentRepository.findByProviderOrderId(orderId)
                    .orElseThrow(() -> new RuntimeException("Payment not found: " + orderId));
            if ( payment.getStatus() == PaymentStatus.COMPLETED) return;
            
            payment.setStatus(PaymentStatus.FAILED);
            payment.setFailureReason("Payment failed via Payment Provider");
            paymentRepository.save(payment);

            Map<String, Object> event = new HashMap<>();
            event.put("paymentId", payment.getId());
            event.put("accountNumber", payment.getAccountNumber());
            event.put("amount", payment.getAmount());
            event.put("reason", "Payment failed via Payment Provider");

            kafkaTemplate.send(PAYMENT_FAILED_TOPIC, payment.getId(), event);

            log.warn("Payment failed: {}", payment.getId());

        } catch (Exception e) {
            log.error("Error handling payment failure: {}", e.getMessage());
        }
    }


}
