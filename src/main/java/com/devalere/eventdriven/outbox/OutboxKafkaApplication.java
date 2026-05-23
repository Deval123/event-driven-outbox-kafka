package com.devalere.eventdriven.outbox;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Outbox Pattern avec Spring Boot + Kafka
 * Serie "Event-Driven en 5 min" - Video 9
 *
 * Architecture :
 *   OrderService : save(order) + save(outboxEvent) dans 1 @Transactional
 *   OutboxRelay  : @Scheduled lit la table outbox, publie sur Kafka
 *   Consumer     : @KafkaListener idempotent (table processed_events)
 *
 * @EnableScheduling active le @Scheduled du relay
 */
@SpringBootApplication
@EnableScheduling
public class OutboxKafkaApplication {

    public static void main(String[] args) {
        SpringApplication.run(OutboxKafkaApplication.class, args);
    }
}
