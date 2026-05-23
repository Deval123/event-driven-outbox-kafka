package com.devalere.eventdriven.outbox.consumer;

import com.devalere.eventdriven.outbox.config.KafkaConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.time.Instant;

/**
 * CONSUMER IDEMPOTENT - Le cuisinier qui verifie les doublons.
 *
 * Ecoute le topic Kafka "order-events".
 * Avant de traiter un event, il verifie dans processed_events
 * si l'event a deja ete traite (par son eventId).
 *
 * Si oui : ignore (log + skip)
 * Si non : traite + enregistre l'eventId
 *
 * C'est grace a ce mecanisme qu'on obtient l'exactly-once
 * semantics cote applicatif, malgre le at-least-once du transport.
 *
 * IMPORTANT : l'eventId vient du champ "id" dans l'OutboxEvent.
 * On utilise le header Kafka ou on le cherche dans le payload.
 * Ici, on utilise la key Kafka (aggregateId) + offset comme ID unique.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderEventConsumer {

    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = KafkaConfig.TOPIC_ORDER_EVENTS,
            groupId = "order-consumer",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onOrderEvent(ConsumerRecord<String, String> record) {
        // Construire un eventId unique a partir du topic+partition+offset
        String eventId = record.topic() + "-" + record.partition() + "-" + record.offset();

        // 1. Verifier l'idempotence
        if (processedEventRepository.existsById(eventId)) {
            log.info("[CONSUMER] Event deja traite, ignore : eventId={}", eventId);
            return;
        }

        try {
            JsonNode payload = objectMapper.readTree(record.value());
            String orderId = payload.has("orderId") ? payload.get("orderId").asText() : "?";
            String customer = payload.has("customerName") ? payload.get("customerName").asText() : "?";
            String product = payload.has("product") ? payload.get("product").asText() : "?";
            String status = payload.has("status") ? payload.get("status").asText() : "?";

            // 2. Traiter l'event (logique metier)
            log.info("[CONSUMER] Event recu de Kafka :");
            log.info("[CONSUMER]   orderId={}, customer={}, product={}, status={}",
                    orderId, customer, product, status);

            // Simuler une action metier (ex: envoyer un email, notifier, etc.)
            if ("CREATED".equals(status)) {
                log.info("[CONSUMER] Notification envoyee : Nouvelle commande #{} de {} pour {}",
                        orderId, customer, product);
            } else if ("CANCELLED".equals(status)) {
                log.info("[CONSUMER] Notification envoyee : Commande #{} annulee", orderId);
            }

            // 3. Enregistrer l'eventId pour l'idempotence
            processedEventRepository.save(ProcessedEvent.builder()
                    .eventId(eventId)
                    .eventType(status)
                    .processedAt(Instant.now())
                    .build());

            log.info("[CONSUMER] Event traite et enregistre : eventId={}", eventId);

        } catch (Exception e) {
            log.error("[CONSUMER] Erreur traitement event : {}", e.getMessage(), e);
            // En production : Dead Letter Queue ou retry policy
        }
    }
}
