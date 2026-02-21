package com.global.kafka.dto;

import java.time.LocalDateTime;

public record OrderMessage(
        String orderId,
        String productName,
        int quantity,
        int price,
        String status,
        LocalDateTime orderedAt
) {}
