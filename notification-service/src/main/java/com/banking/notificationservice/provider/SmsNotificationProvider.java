package com.banking.notificationservice.provider;

import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component("sms")
public class SmsNotificationProvider implements NotificationProvider {

    @Override
    public void send(String to, String subject, String message) {
        log.info("Sending SMS message: {} \n Subject: {} \n Message: {}", to, subject, message);
    }
}
