package com.payroutesim.processor.strategy;

import com.payroutesim.processor.model.Transaction;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Priority Routing Strategy Implementation
 * Routes high-priority transactions through optimized, low-latency pipeline
 */
@Slf4j
@Component("priorityRoute")
public class PriorityRoute implements RoutingStrategy {
    
    private static final String STRATEGY_NAME = "PRIORITY";
    private static final String ROUTE_PREFIX = "route://priority/";
    
    @Override
    public RouteResult route(Transaction transaction) {
        long startTime = System.currentTimeMillis();
        
        log.info("Processing transaction {} with Priority routing strategy", 
                transaction.getTransactionId());
        
        // Priority routing logic: always use fast lane, route based on payment method
        String route;
        String paymentMethod = transaction.getPaymentMethod().toLowerCase();
        
        if (paymentMethod.contains("card")) {
            route = ROUTE_PREFIX + "card-fast";
        } else if (paymentMethod.contains("bank") || paymentMethod.contains("ach")) {
            route = ROUTE_PREFIX + "bank-fast";
        } else {
            route = ROUTE_PREFIX + "alternative-fast";
        }
        
        // Simulate faster processing time (typically 5-15ms for priority route)
        try {
            Thread.sleep(8);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        long processingTime = System.currentTimeMillis() - startTime;
        
        RouteResult result = new RouteResult();
        result.setTransactionId(transaction.getTransactionId());
        result.setRoute(route);
        result.setStrategy(STRATEGY_NAME);
        result.setProcessingTimeMs(processingTime);
        result.setStatus("ROUTED");
        
        log.debug("Transaction {} routed to {} in {}ms (Priority)", 
                transaction.getTransactionId(), route, processingTime);
        
        return result;
    }
    
    @Override
    public String getStrategyName() {
        return STRATEGY_NAME;
    }
}

