package com.banking.notificationservice.factory;

import java.util.Map;

import org.springframework.stereotype.Component;

import com.banking.notificationservice.provider.NotificationProvider;
import com.banking.notificationservice.provider.SmsNotificationProvider;

@Component
public class NotificationProviderFactory {

    private final Map<String, NotificationProvider> providers;

    public NotificationProviderFactory(
            Map<String, NotificationProvider> providers) {
        this.providers = providers;
    }

    public NotificationProvider getProvider(String provider) {
        NotificationProvider notificationProvider =
            providers.get(provider.toLowerCase());

        if (notificationProvider == null) {
            throw new IllegalArgumentException(
                "Unsupported notification provider: " + provider
            );
        }

        return notificationProvider;
    }
}
