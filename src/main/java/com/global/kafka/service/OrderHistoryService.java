package com.global.kafka.service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.springframework.stereotype.Service;

import com.global.kafka.dto.OrderMessage;

@Service
public class OrderHistoryService {

    private final List<OrderMessage> receivedOrders = Collections.synchronizedList(new ArrayList<>());

    public void save(OrderMessage order) {
        receivedOrders.add(order);
    }

    public List<OrderMessage> getAll() {
        return Collections.unmodifiableList(receivedOrders);
    }

    public int count() {
        return receivedOrders.size();
    }
}
