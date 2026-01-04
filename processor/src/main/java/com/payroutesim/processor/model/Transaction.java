package com.payroutesim.processor.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * Transaction model representing payment requests
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Transaction {
    @JsonProperty("transaction_id")
    private String transactionId;
    
    private Double amount;
    private String currency;
    
    @JsonProperty("merchant_id")
    private String merchantId;
    
    @JsonProperty("payment_method")
    private String paymentMethod;
    
    private String priority;
    private Map<String, Object> metadata;
    private Double timestamp;
}

