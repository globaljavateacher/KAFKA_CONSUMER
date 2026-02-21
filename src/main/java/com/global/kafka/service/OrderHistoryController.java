package com.global.kafka.service;

import java.util.List;
import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.global.kafka.dto.OrderMessage;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@RestController
@RequestMapping("/orders")
public class OrderHistoryController {

    private final OrderHistoryService historyService;

    public OrderHistoryController(OrderHistoryService historyService) {
        this.historyService = historyService;
    }

    @GetMapping
    public ResponseEntity<Map<String, Object>> getAllOrders() {
        List<OrderMessage> orders = historyService.getAll();
        return ResponseEntity.ok(Map.of(
                "totalCount", historyService.count(),
                "orders", orders
        ));
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of(
                "status", "UP",
                "service", "consumer-service"
        ));
    }
}
