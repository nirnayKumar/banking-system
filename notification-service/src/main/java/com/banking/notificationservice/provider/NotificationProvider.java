package com.banking.notificationservice.provider;

public interface NotificationProvider {
    void send(String to, String subject, String message);
}
