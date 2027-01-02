package com.banking.transactionservice.service;

import java.util.UUID;

import org.springframework.stereotype.Service;

import com.banking.transactionservice.entity.OutboxEvent;
import com.banking.transactionservice.entity.enums.OutboxEventType;
import com.banking.transactionservice.repository.OutboxEventRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

@Service
@Slf4j
@RequiredArgsConstructor
public class OutboxService {
    
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;
    
    public void saveEvent(
        String aggregateType,
        String aggregateId,
        OutboxEventType eventType,
        Object event
    ){
        try{
            String eventId = UUID.randomUUID().toString();
            
            ObjectNode payload = objectMapper.valueToTree(event);
            payload.put("eventId", eventId);
            
            OutboxEvent outboxEvent = new OutboxEvent();
            outboxEvent.setType(eventType.getValue());
            outboxEvent.setAggregateId(aggregateId);
            outboxEvent.setAggregateType(aggregateType);
            outboxEvent.setPayload(objectMapper.writeValueAsString(payload));
            
            outboxEventRepository.save(outboxEvent);
            log.info("{} event saved to outbox",eventType.getValue());
        }catch(Exception e){
            log.error("error saving {} event to outbox",eventType.getValue());
            throw new RuntimeException(e.getMessage());
        }
    }   

}
