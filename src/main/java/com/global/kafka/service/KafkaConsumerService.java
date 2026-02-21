package com.global.kafka.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.global.kafka.dto.OrderMessage;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class KafkaConsumerService {

    private final OrderHistoryService historyService;
    private final OrderProcessingService processingService;
    private final ObjectMapper objectMapper;  // ✅ ObjectMapper로 직접 역직렬화

    public KafkaConsumerService(OrderHistoryService historyService,
                                OrderProcessingService processingService,
                                ObjectMapper objectMapper) {
        this.historyService = historyService;
        this.processingService = processingService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = "${kafka.topic.order}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consumeOrder(ConsumerRecord<String, String> record) {
        try {
            // ✅ JSON String → OrderMessage로 변환
            OrderMessage order = objectMapper.readValue(record.value(), OrderMessage.class);

            log.info("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
            log.info("📩 주문 수신!");
            log.info("   Topic     : {}", record.topic());
            log.info("   Partition : {}", record.partition());
            log.info("   Offset    : {}", record.offset());
            log.info("   OrderId   : {}", order.orderId());
            log.info("   Product   : {} x {}개 ({}원)",
                    order.productName(), order.quantity(), order.price());
            log.info("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");

            processingService.process(order);
            historyService.save(order);

        } catch (JsonProcessingException e) {
            log.error("❌ JSON 변환 실패 | error={}", e.getMessage());
        }
    }
}