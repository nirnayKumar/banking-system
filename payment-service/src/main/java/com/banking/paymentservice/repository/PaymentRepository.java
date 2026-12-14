package com.banking.paymentservice.repository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.banking.paymentservice.entity.Payment;
import java.util.Optional;


public interface PaymentRepository extends JpaRepository<Payment,String>{
    public Optional<Payment> findByProviderOrderId(String providerOrderId);
}
