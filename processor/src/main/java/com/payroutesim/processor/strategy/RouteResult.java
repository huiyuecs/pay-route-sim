package com.payroutesim.processor.strategy;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Result of routing a transaction
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class RouteResult {
    private String transactionId;
    private String route;
    private String strategy;
    private Long processingTimeMs;
    private String status;
}

