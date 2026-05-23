package com.devalere.eventdriven.outbox.outbox.relay;

import com.devalere.eventdriven.outbox.config.KafkaConfig;
import com.devalere.eventdriven.outbox.outbox.model.OutboxEvent;
import com.devalere.eventdriven.outbox.outbox.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * OUTBOX RELAY - Le commis de cuisine.
 *
 * Toutes les 5 secondes (@Scheduled), il :
 *   1. Lit les events non envoyes (sent=false)
 *   2. Publie chaque event sur Kafka (kafkaTemplate.send)
 *   3. Marque sent=true apres confirmation de Kafka
 *
 * Garantie at-least-once :
 *   - Si Kafka est down, l'event reste sent=false
 *   - Le relay retente au prochain cycle
 *   - Si le relay crash apres le send mais avant le update,
 *     l'event sera republie (d'ou l'idempotence cote consumer)
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxRelay {

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    /**
     * Polling toutes les 5 secondes.
     * fixedDelay = attend 5s APRES la fin du cycle precedent.
     */
    @Scheduled(fixedDelay = 5000)
    public void processOutbox() {
        // 1. Lire les events en attente
        List<OutboxEvent> pendingEvents = outboxEventRepository
                .findBySentFalseOrderByCreatedAtAsc();

        if (pendingEvents.isEmpty()) {
            return; // Rien a faire, pas de log inutile
        }

        log.info("[RELAY] {} event(s) en attente dans l'outbox", pendingEvents.size());

        for (OutboxEvent event : pendingEvents) {
            try {
                // 2. Publier sur Kafka
                kafkaTemplate.send(
                        KafkaConfig.TOPIC_ORDER_EVENTS,
                        event.getAggregateId(),  // key = orderId (ordering garanti)
                        event.getPayload()
                ).whenComplete((result, ex) -> {
                    if (ex == null) {
                        // 3a. Succes : marquer sent=true
                        event.setSent(true);
                        outboxEventRepository.save(event);
                        log.info("[RELAY] Event publie sur Kafka : id={}, type={}, key={}",
                                event.getId(), event.getEventType(), event.getAggregateId());
                    } else {
                        // 3b. Echec : garder sent=false (retry au prochain cycle)
                        log.error("[RELAY] Echec publication Kafka pour event {} : {}",
                                event.getId(), ex.getMessage());
                    }
                });

            } catch (Exception e) {
                log.error("[RELAY] Erreur inattendue pour event {} : {}",
                        event.getId(), e.getMessage());
                // L'event reste sent=false, sera retente
            }
        }
    }
}
