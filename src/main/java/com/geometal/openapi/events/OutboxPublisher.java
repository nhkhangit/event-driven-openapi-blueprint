package com.geometal.openapi.events;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

/**
 * Transactional Outbox reference ensuring database state changes and Kafka events stay atomic.
 */
public final class OutboxPublisher {

    public enum Status {
        PENDING,
        PUBLISHED,
        FAILED
    }

    public record OutboxRecord(
            String eventId,
            String topic,
            String aggregateId,
            String payloadJson,
            Status status,
            int attempts,
            Instant createdAt
    ) {}

    @FunctionalInterface
    public interface KafkaProducerPort {
        boolean send(String topic, String key, String payloadJson);
    }

    private final List<OutboxRecord> records = new ArrayList<>();
    private final int maxAttempts;

    public OutboxPublisher(int maxAttempts) {
        this.maxAttempts = Math.max(1, maxAttempts);
    }

    public synchronized OutboxRecord enqueue(String topic, String aggregateId, String payloadJson) {
        OutboxRecord rec = new OutboxRecord(
                UUID.randomUUID().toString(),
                topic,
                aggregateId,
                payloadJson,
                Status.PENDING,
                0,
                Instant.now()
        );
        records.add(rec);
        return rec;
    }

    public synchronized int publishPending(KafkaProducerPort producer) {
        int publishedCount = 0;
        for (int i = 0; i < records.size(); i++) {
            OutboxRecord rec = records.get(i);
            if (rec.status() != Status.PENDING) {
                continue;
            }
            int nextAttempt = rec.attempts() + 1;
            boolean ok = producer.send(rec.topic(), rec.aggregateId(), rec.payloadJson());
            Status nextStatus = ok
                    ? Status.PUBLISHED
                    : (nextAttempt >= maxAttempts ? Status.FAILED : Status.PENDING);
            records.set(i, new OutboxRecord(
                    rec.eventId(),
                    rec.topic(),
                    rec.aggregateId(),
                    rec.payloadJson(),
                    nextStatus,
                    nextAttempt,
                    rec.createdAt()
            ));
            if (ok) {
                publishedCount++;
            }
        }
        return publishedCount;
    }

    public synchronized List<OutboxRecord> snapshot() {
        return Collections.unmodifiableList(new ArrayList<>(records));
    }
}
