package com.devalere.eventdriven.outbox.outbox.model;

import jakarta.persistence.*;
import lombok.*;

import java.time.Instant;

/**
 * OUTBOX EVENT - Le bon de commande dans le passe-plats.
 *
 * Chaque event metier est d'abord insere ici (meme TX que la donnee metier),
 * puis le relay le publie sur Kafka et passe sent a true.
 *
 * Structure :
 *   id            : identifiant unique de l'event (UUID)
 *   aggregateType : type d'aggregate (ex: "Order")
 *   aggregateId   : identifiant de l'aggregate (ex: orderId)
 *   eventType     : type d'event (ex: "ORDER_CREATED")
 *   payload       : contenu JSON de l'event
 *   sent          : false = en attente, true = publie sur Kafka
 *   createdAt     : quand l'event a ete cree
 */
@Entity
@Table(name = "outbox_events")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OutboxEvent {

    @Id
    private String id;

    @Column(name = "aggregate_type", nullable = false)
    private String aggregateType;

    @Column(name = "aggregate_id", nullable = false)
    private String aggregateId;

    @Column(name = "event_type", nullable = false)
    private String eventType;

    @Column(name = "payload", nullable = false, length = 4000)
    private String payload;

    @Column(name = "sent", nullable = false)
    private boolean sent;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;
}
