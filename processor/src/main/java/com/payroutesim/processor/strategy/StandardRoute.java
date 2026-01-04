package com.payroutesim.processor.strategy;

import com.payroutesim.processor.model.Transaction;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Standard Routing Strategy Implementation
 * Routes standard priority transactions through the standard processing pipeline
 */
@Slf4j
@Component("standardRoute")
public class StandardRoute implements RoutingStrategy {
    
    private static final String STRATEGY_NAME = "STANDARD";
    private static final String ROUTE_PREFIX = "route://standard/";
    
    @Override
    public RouteResult route(Transaction transaction) {
        long startTime = System.currentTimeMillis();
        
        log.info("Processing transaction {} with Standard routing strategy", 
                transaction.getTransactionId());
        
        // Standard routing logic: route based on amount thresholds
        String route;
        if (transaction.getAmount() < 1000) {
            route = ROUTE_PREFIX + "low-value";
        } else if (transaction.getAmount() < 10000) {
            route = ROUTE_PREFIX + "mid-value";
        } else {
            route = ROUTE_PREFIX + "high-value";
        }
        
        // Simulate processing time (typically 10-30ms for standard route)
        try {
            Thread.sleep(15);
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
        
        log.debug("Transaction {} routed to {} in {}ms", 
                transaction.getTransactionId(), route, processingTime);
        
        return result;
    }
    
    @Override
    public String getStrategyName() {
        return STRATEGY_NAME;
    }
}

