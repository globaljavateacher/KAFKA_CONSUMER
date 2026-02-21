package com.global.kafka.service;

import org.springframework.stereotype.Service;

import com.global.kafka.dto.OrderMessage;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class OrderProcessingService {

    public void process(OrderMessage order) {
        log.info("⚙️  주문 처리 중... | orderId={}", order.orderId());
        checkStock(order);
        int totalPrice = order.price() * order.quantity();
        log.info("💰 총 결제 금액: {}원", String.format("%,d", totalPrice));
        log.info("✅ 주문 처리 완료 | orderId={}", order.orderId());
    }

    private void checkStock(OrderMessage order) {
        log.info("📦 재고 확인 | product={} | qty={}", order.productName(), order.quantity());
    }
}
