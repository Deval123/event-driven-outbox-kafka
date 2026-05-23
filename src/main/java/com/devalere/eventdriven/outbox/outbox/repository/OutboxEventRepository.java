package com.devalere.eventdriven.outbox.outbox.repository;

import com.devalere.eventdriven.outbox.outbox.model.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * OUTBOX REPOSITORY - Acces a la table outbox.
 *
 * Le relay lit les events non envoyes (sent=false)
 * et les publie sur Kafka.
 */
@Repository
public interface OutboxEventRepository extends JpaRepository<OutboxEvent, String> {

    /**
     * Events en attente de publication sur Kafka.
     * Ordonnes par date de creation (FIFO).
     */
    List<OutboxEvent> findBySentFalseOrderByCreatedAtAsc();
}
