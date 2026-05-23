package com.devalere.eventdriven.outbox.model;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * ENTITE METIER - La commande.
 * Sauvegardee dans la table "orders".
 */
@Entity
@Table(name = "orders")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Order {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String customerName;

    private String product;

    private int quantity;

    private BigDecimal totalAmount;

    private String status;

    private Instant createdAt;
}
