package com.devalere.eventdriven.outbox.consumer;

import jakarta.persistence.*;
import lombok.*;

import java.time.Instant;

/**
 * PROCESSED EVENT - Garde-fou pour l'idempotence.
 *
 * Chaque event_id traite est enregistre ici.
 * Si le consumer recoit un doublon (at-least-once),
 * il verifie dans cette table et ignore l'event.
 */
@Entity
@Table(name = "processed_events")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ProcessedEvent {

    @Id
    private String eventId;

    private String eventType;

    private Instant processedAt;
}
