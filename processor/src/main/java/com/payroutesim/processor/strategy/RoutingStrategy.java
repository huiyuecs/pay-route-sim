package com.payroutesim.processor.strategy;

import com.payroutesim.processor.model.Transaction;

/**
 * Routing Strategy Interface
 * Defines the contract for different routing strategies using Strategy Pattern
 */
public interface RoutingStrategy {
    
    /**
     * Route a transaction based on the strategy implementation
     * 
     * @param transaction the transaction to route
     * @return routing result containing route information
     */
    RouteResult route(Transaction transaction);
    
    /**
     * Get the strategy name
     * 
     * @return strategy identifier
     */
    String getStrategyName();
}

