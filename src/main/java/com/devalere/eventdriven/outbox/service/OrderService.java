package com.devalere.eventdriven.outbox.service;

import com.devalere.eventdriven.outbox.model.Order;
import com.devalere.eventdriven.outbox.outbox.model.OutboxEvent;
import com.devalere.eventdriven.outbox.outbox.repository.OutboxEventRepository;
import com.devalere.eventdriven.outbox.repository.OrderRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * ORDER SERVICE - Le serveur du restaurant.
 *
 * POINT CLE : dans le meme @Transactional, on fait :
 *   1. orderRepository.save(order)      -> table orders
 *   2. outboxEventRepository.save(event) -> table outbox_events
 *
 * PAS d'appel a Kafka ici ! Le relay s'en charge.
 *
 * Si l'un des deux save echoue, les deux sont rollback.
 * C'est la garantie d'atomicite du Outbox Pattern.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    /**
     * Creer une commande + deposer l'event dans l'outbox.
     * TOUT dans la meme transaction.
     */
    @Transactional
    public Order createOrder(String customerName, String product, int quantity, BigDecimal price) {
        // 1. Sauvegarder la commande (table orders)
        Order order = Order.builder()
                .customerName(customerName)
                .product(product)
                .quantity(quantity)
                .totalAmount(price.multiply(BigDecimal.valueOf(quantity)))
                .status("CREATED")
                .createdAt(Instant.now())
                .build();
        order = orderRepository.save(order);

        log.info("[SERVICE] Commande #{} sauvegardee (total: {} EUR)",
                order.getId(), order.getTotalAmount());

        // 2. Deposer l'event dans l'outbox (meme TX !)
        saveOutboxEvent(order, "ORDER_CREATED");

        return order;
    }

    /**
     * Annuler une commande + deposer l'event dans l'outbox.
     */
    @Transactional
    public Order cancelOrder(Long orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new IllegalArgumentException("Commande introuvable : " + orderId));

        order.setStatus("CANCELLED");
        order = orderRepository.save(order);

        log.info("[SERVICE] Commande #{} annulee", order.getId());

        saveOutboxEvent(order, "ORDER_CANCELLED");

        return order;
    }

    /**
     * Scenario de demo : creer 3 commandes.
     */
    @Transactional
    public void demo() {
        createOrder("Devalere", "MacBook Pro", 1, new BigDecimal("2499.99"));
        createOrder("Alice", "Magic Keyboard", 2, new BigDecimal("149.99"));
        createOrder("Bob", "AirPods Pro", 1, new BigDecimal("279.99"));
        log.info("[DEMO] 3 commandes creees avec 3 events dans l'outbox");
    }

    // ===================================================
    // Helper : creer l'OutboxEvent
    // ===================================================
    private void saveOutboxEvent(Order order, String eventType) {
        try {
            String payload = objectMapper.writeValueAsString(Map.of(
                    "orderId", order.getId(),
                    "customerName", order.getCustomerName(),
                    "product", order.getProduct(),
                    "quantity", order.getQuantity(),
                    "totalAmount", order.getTotalAmount(),
                    "status", order.getStatus(),
                    "timestamp", Instant.now().toString()
            ));

            OutboxEvent outboxEvent = OutboxEvent.builder()
                    .id(UUID.randomUUID().toString())
                    .aggregateType("Order")
                    .aggregateId(String.valueOf(order.getId()))
                    .eventType(eventType)
                    .payload(payload)
                    .sent(false)
                    .createdAt(Instant.now())
                    .build();

            outboxEventRepository.save(outboxEvent);

            log.info("[OUTBOX] Event depose dans l'outbox : id={}, type={}, aggregateId={}",
                    outboxEvent.getId(), eventType, order.getId());

        } catch (JsonProcessingException e) {
            throw new RuntimeException("Erreur serialisation event outbox", e);
        }
    }
}
