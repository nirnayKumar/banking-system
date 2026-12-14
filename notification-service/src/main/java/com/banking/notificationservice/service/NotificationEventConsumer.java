package com.banking.notificationservice.service;

import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@RequiredArgsConstructor
@Slf4j
public class NotificationEventConsumer {
    private final NotificationService notificationService;

    @KafkaListener(topics = "transaction.otp.generated")
    public void consumeOtpGenerated(@Payload Map<String, Object> payload) {
        log.info("Received Otp generated event");
        try {
            String otp = payload.get("otp").toString();
            String reason = payload.get("reason").toString();
            String amount = payload.get("amount").toString();
            String accountNumber = payload.get("accountNumber").toString();
            String transactionId = payload.get("transactionId").toString();

            notificationService.sendOtp( accountNumber,
                "TRANSACTION VERIFICATION REQUIRED",
                String.format(
                    "Suspicious activity detected on your account. "+
                    "Reason: %s " +
                    "A transaction of %s is pending verification. "+
                    "Your OTP is: %s. Valid for 6 minutes." +
                    "If it wasnt you - ignore this message."
                    , reason,amount)
            );

            
        } catch (Exception e) {
            log.info("Error sending OTP notification: {}",e.getMessage());
        }


    }

    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(@Payload Map<String,Object> payload){
        try {
            
            String senderAccountNumber = payload.get("senderAccountNumber").toString();
            String receiverAccountNumber = payload.get("receiverAccountNumber").toString();
            String amount = payload.get("amount").toString();

            notificationService.sendOtp(senderAccountNumber,"DEBIT ALERT" ,
                String.format("%s debited from account %s", amount,senderAccountNumber)
            );

            notificationService.sendOtp(receiverAccountNumber,"DEBIT ALERT" ,
                String.format("%s credited on account %s", amount,receiverAccountNumber)
            );

        } catch (Exception e) {
            log.info("Error sending transaction completed notificatio: {}",e.getMessage());
        }
    }

    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetection(@Payload Map<String,Object> payload){
        try {
            String accountNumber = payload.get("accountNumber").toString();
            String reason = payload.get("reason").toString();

            notificationService.sendOtp(accountNumber, "SUSPICIOUS ACTIVITY DETECTED", 
                String.format("Your account %s has been blocked. "+
                    "Reason: %s "+
                    "Please contact your bank."
                , accountNumber,reason)
            );

        } catch (Exception e) {
            // TODO: handle exception
            log.info("Error sending fraud detection notification: {}",e.getMessage());    
        }
    }

    @KafkaListener(topics = "transaction.refunded")
    public void consumeTransctionRefunded(@Payload Map<String,Object> payload){
        try {
            String accountNumber = payload.get("accountNumber").toString();
            String amount = payload.get("amount").toString();
            String reason = payload.get("reason").toString();

            notificationService.sendOtp(accountNumber, "REFUNDED PROCESSED", 
                String.format("Your transaction of %s was cancelled. "+
                    "Reason: %s "+
                    "%s has been refunded to %s."
                , amount, reason, amount,accountNumber)
            );

        } catch (Exception e) {
            // TODO: handle exception
            log.info("Error sending transaction refunded notification: {}",e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.successful")
    public void consumrPaymentSuccessful(@Payload Map<String,Object> payload){
        try {
            String accountNumber = payload.get("accountNumber").toString();
            String amount = payload.get("amount").toString();
            String razorPaymentId = payload.get("razorPaymentId").toString();

            notificationService.sendOtp(accountNumber, "PAYMEMT SUCCESSFUL", 
                String.format(
                    "Payment of %s completed. "+
                    "Razorpay ID: %s "
                , amount, razorPaymentId)
            );

        } catch (Exception e) {
            // TODO: handle exception
            log.info("Error sending payment successful notification: {}",e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.failed")
    public void consumePaymentFailed(@Payload Map<String,Object> payload){
        try {
            String accountNumber = payload.get("accountNumber").toString();
            String amount = payload.get("amount").toString();

            notificationService.sendOtp(accountNumber,"PAYMENT FAILED",
                String.format(
                    "Your payment of %s was not processed. "+
                    "Please try again or contact support."
                    , amount)
             );
            
        } catch (Exception e) {
            // TODO: handle exception
            log.info("Error sending payment failed notification: {}", e.getMessage());
        }
    }
}
