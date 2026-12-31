package com.banking.notificationservice.service;

import org.springframework.stereotype.Service;

import com.banking.notificationservice.factory.NotificationProviderFactory;
import com.banking.notificationservice.provider.NotificationProvider;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationService {
    private final NotificationProviderFactory notificationProviderFactory;

    public void sendOtp(String recipient, String provider,String accountNumber, String subject, String message) {
        NotificationProvider notificationProvider = notificationProviderFactory.getProvider(provider);
        
        notificationProvider.send(recipient,accountNumber, message);
    }
}
