package com.banking.transactionservice.repository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.banking.transactionservice.entity.OutboxEvent;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, String> {

}
