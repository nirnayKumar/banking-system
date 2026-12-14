package com.banking.notificationservice.service;

import org.springframework.stereotype.Service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j 
@Service 
@RequiredArgsConstructor 
public class NotificationService {
    public void sendOtp(String accountNumber,String subject,String message){
        log.info("````````````````````````");    
        log.info("Account: {}",accountNumber);    
        log.info("Subject: {}",subject);    
        log.info("Message: {}",message);    
        log.info("````````````````````````");    
    }
}
