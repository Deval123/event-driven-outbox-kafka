# Event-Driven en 5 min - Video 9

## Outbox Pattern avec Spring Boot + Kafka

Projet de demonstration pour la serie YouTube **"Event-Driven en 5 min"** par [@Devalere](https://youtube.com/@Devalere).

---

### Architecture Outbox Pattern

```
OrderService                    OutboxRelay              Kafka              Consumer
+-----------------------+   +------------------+   +-------------+   +------------------+
| @Transactional        |   | @Scheduled(5s)   |   |             |   | @KafkaListener   |
|                       |   |                  |   |             |   |                  |
| 1. orderRepo.save()   |   | 3. SELECT WHERE  |   | order-events|   | 5. Idempotency   |
| 2. outboxRepo.save()  |   |    sent=false    |-->|   (topic)   |-->|    check         |
|                       |   | 4. kafka.send()  |   |             |   | 6. Process event |
| COMMIT (atomique)     |   |    sent=true     |   |             |   | 7. Save eventId  |
+-----------------------+   +------------------+   +-------------+   +------------------+
         |                           |
         v                           v
   +----------+              +----------+
   | orders   |              | outbox   |
   | (table)  |              | (table)  |
   +----------+              +----------+
        MEME BASE DE DONNEES (H2)
```

### Lancer le projet

```bash
# 1. Demarrer Kafka (KRaft, sans Zookeeper)
docker-compose up -d

# 2. Lancer l'application
./mvnw spring-boot:run
```

### Tester

**1. Demo (3 commandes automatiques) :**
```bash
curl -X POST http://localhost:8080/api/orders/demo
```

**2. Creer une commande :**
```bash
curl -X POST "http://localhost:8080/api/orders?customer=Devalere&product=MacBook&quantity=1&price=2499.99"
```

**3. Annuler une commande :**
```bash
curl -X DELETE http://localhost:8080/api/orders/1
```

**4. Voir les commandes :**
```bash
curl http://localhost:8080/api/orders
```

**5. Voir l'outbox (debug) :**
```bash
curl http://localhost:8080/api/outbox
curl http://localhost:8080/api/outbox/pending
```

### Points cles dans les logs

```
[SERVICE] Commande #1 sauvegardee (total: 2499.99 EUR)
[OUTBOX] Event depose dans l'outbox : id=uuid, type=ORDER_CREATED, aggregateId=1
[RELAY] 1 event(s) en attente dans l'outbox
[RELAY] Event publie sur Kafka : id=uuid, type=ORDER_CREATED, key=1
[CONSUMER] Event recu de Kafka :
[CONSUMER]   orderId=1, customer=Devalere, product=MacBook, status=CREATED
[CONSUMER] Notification envoyee : Nouvelle commande #1 de Devalere pour MacBook
[CONSUMER] Event traite et enregistre : eventId=order-events-0-0
```

### Concepts demontres

- **Outbox Pattern** : save metier + save outbox dans 1 @Transactional
- **Polling Relay** : @Scheduled lit l'outbox, publie sur Kafka
- **At-least-once** : le relay retente si Kafka est down
- **Consumer idempotent** : table processed_events pour gerer les doublons
- **Callback Kafka** : onSuccess (sent=true) / onFailure (retry)

### Stack

- Java 17+ / Spring Boot 3.2.5
- Spring Kafka (KafkaTemplate + @KafkaListener)
- Spring Data JPA / H2
- @Scheduled (Polling Relay)
- Docker Compose (Kafka KRaft, sans Zookeeper)

---

*Made with love by Devalere - @Devalere*
