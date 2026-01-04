package com.payroutesim.processor;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

/**
 * PayRouteSim Processor Application
 * High-performance payment routing engine with Strategy Pattern
 */
@SpringBootApplication
@EnableKafka
public class ProcessorApplication {

    public static void main(String[] args) {
        SpringApplication.run(ProcessorApplication.class, args);
    }
}

