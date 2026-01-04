package com.payroutesim.processor.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.payroutesim.processor.model.Transaction;
import com.payroutesim.processor.service.RoutingService;
import com.payroutesim.processor.strategy.RouteResult;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Kafka Consumer for transaction-auth topic
 * Processes transactions asynchronously using the routing service
 */
@Slf4j
@Component
public class TransactionConsumer {
    
    private final RoutingService routingService;
    private final ObjectMapper objectMapper;
    private final ExecutorService executorService;
    
    public TransactionConsumer(RoutingService routingService, ObjectMapper objectMapper) {
        this.routingService = routingService;
        this.objectMapper = objectMapper;
        // Use thread pool for concurrent processing
        this.executorService = Executors.newFixedThreadPool(50);
    }
    
    @KafkaListener(
            topics = "transaction-auth",
            groupId = "processor-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeTransaction(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            Acknowledgment acknowledgment
    ) {
        CompletableFuture.runAsync(() -> {
            try {
                // Deserialize transaction
                Transaction transaction = objectMapper.readValue(message, Transaction.class);
                
                log.debug("Received transaction: {}", transaction.getTransactionId());
                
                // Route transaction using strategy pattern
                RouteResult result = routingService.routeTransaction(transaction);
                
                log.info("Transaction {} routed successfully to {} using {} strategy", 
                        result.getTransactionId(), 
                        result.getRoute(), 
                        result.getStrategy());
                
            } catch (Exception e) {
                log.error("Error processing transaction from Kafka: {}", e.getMessage(), e);
            } finally {
                // Acknowledge message
                acknowledgment.acknowledge();
            }
        }, executorService);
    }
}

