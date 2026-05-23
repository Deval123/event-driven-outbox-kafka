package com.devalere.eventdriven.outbox.controller;

import com.devalere.eventdriven.outbox.model.Order;
import com.devalere.eventdriven.outbox.outbox.model.OutboxEvent;
import com.devalere.eventdriven.outbox.outbox.repository.OutboxEventRepository;
import com.devalere.eventdriven.outbox.repository.OrderRepository;
import com.devalere.eventdriven.outbox.service.OrderService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

/**
 * ORDER CONTROLLER - Endpoints de l'API.
 *
 * POST /api/orders                -> Creer une commande
 * POST /api/orders/demo           -> Scenario demo (3 commandes)
 * DELETE /api/orders/{id}         -> Annuler une commande
 * GET /api/orders                 -> Lister les commandes
 * GET /api/outbox                 -> Voir l'etat de l'outbox
 * GET /api/outbox/pending         -> Events en attente
 */
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;
    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;

    // ===================================================
    // POST - Creer une commande
    // ===================================================
    @PostMapping("/orders")
    public ResponseEntity<Map<String, Object>> createOrder(
            @RequestParam String customer,
            @RequestParam String product,
            @RequestParam(defaultValue = "1") int quantity,
            @RequestParam BigDecimal price) {
        Order order = orderService.createOrder(customer, product, quantity, price);
        return ResponseEntity.ok(Map.of(
                "message", "Commande creee + event depose dans l'outbox",
                "orderId", order.getId(),
                "totalAmount", order.getTotalAmount(),
                "status", order.getStatus()
        ));
    }

    // ===================================================
    // POST - Demo (3 commandes)
    // ===================================================
    @PostMapping("/orders/demo")
    public ResponseEntity<Map<String, Object>> demo() {
        orderService.demo();
        return ResponseEntity.ok(Map.of(
                "message", "Demo terminee : 3 commandes creees avec 3 events dans l'outbox",
                "info", "Le relay publiera les events sur Kafka dans les prochaines secondes"
        ));
    }

    // ===================================================
    // DELETE - Annuler une commande
    // ===================================================
    @DeleteMapping("/orders/{id}")
    public ResponseEntity<Map<String, Object>> cancelOrder(@PathVariable Long id) {
        Order order = orderService.cancelOrder(id);
        return ResponseEntity.ok(Map.of(
                "message", "Commande annulee + event depose dans l'outbox",
                "orderId", order.getId(),
                "status", order.getStatus()
        ));
    }

    // ===================================================
    // GET - Lister les commandes
    // ===================================================
    @GetMapping("/orders")
    public ResponseEntity<List<Order>> getOrders() {
        return ResponseEntity.ok(orderRepository.findAll());
    }

    // ===================================================
    // GET - Voir l'outbox (debug)
    // ===================================================
    @GetMapping("/outbox")
    public ResponseEntity<List<OutboxEvent>> getOutbox() {
        return ResponseEntity.ok(outboxEventRepository.findAll());
    }

    // ===================================================
    // GET - Events en attente dans l'outbox
    // ===================================================
    @GetMapping("/outbox/pending")
    public ResponseEntity<List<OutboxEvent>> getPendingEvents() {
        return ResponseEntity.ok(outboxEventRepository.findBySentFalseOrderByCreatedAtAsc());
    }
}
