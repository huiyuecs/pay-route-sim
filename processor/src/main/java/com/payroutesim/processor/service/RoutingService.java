package com.payroutesim.processor.service;

import com.payroutesim.processor.model.Transaction;
import com.payroutesim.processor.strategy.PriorityRoute;
import com.payroutesim.processor.strategy.RouteResult;
import com.payroutesim.processor.strategy.RoutingStrategy;
import com.payroutesim.processor.strategy.StandardRoute;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

/**
 * Routing Service using Dependency Injection with Strategy Pattern
 * Selects and executes the appropriate routing strategy based on transaction priority
 */
@Slf4j
@Service
public class RoutingService {
    
    private final RoutingStrategy standardRoute;
    private final RoutingStrategy priorityRoute;
    private final Counter transactionCounter;
    private final Timer routingTimer;
    
    /**
     * Constructor-based dependency injection
     */
    public RoutingService(
            @Qualifier("standardRoute") RoutingStrategy standardRoute,
            @Qualifier("priorityRoute") RoutingStrategy priorityRoute,
            MeterRegistry meterRegistry
    ) {
        this.standardRoute = standardRoute;
        this.priorityRoute = priorityRoute;
        this.transactionCounter = Counter.builder("transaction_count")
                .tag("service", "processor")
                .register(meterRegistry);
        this.routingTimer = Timer.builder("routing_duration_seconds")
                .register(meterRegistry);
    }
    
    /**
     * Route a transaction using the appropriate strategy
     * 
     * @param transaction the transaction to route
     * @return routing result
     */
    public RouteResult routeTransaction(Transaction transaction) {
        RoutingStrategy strategy = selectStrategy(transaction);
        
        return routingTimer.recordCallable(() -> {
            RouteResult result = strategy.route(transaction);
            transactionCounter.increment();
            return result;
        });
    }
    
    /**
     * Select routing strategy based on transaction priority
     * 
     * @param transaction the transaction
     * @return appropriate routing strategy
     */
    private RoutingStrategy selectStrategy(Transaction transaction) {
        if ("priority".equalsIgnoreCase(transaction.getPriority())) {
            return priorityRoute;
        }
        return standardRoute;
    }
}

