package com.geometal.openapi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.geometal.openapi.events.OutboxPublisher;
import com.geometal.openapi.events.OutboxPublisher.Status;
import com.geometal.openapi.idempotency.IdempotencyStore;
import com.geometal.openapi.webhook.WebhookSigner;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class EventDrivenOpenApiTest {

    @Test
    void idempotencyStoreReplaysSamePayloadAndRejectsConflict() {
        IdempotencyStore store = new IdempotencyStore();
        AtomicInteger sideEffects = new AtomicInteger(0);

        var first = store.execute("req-001", "{\"amount\":5000}", () -> {
            sideEffects.incrementAndGet();
            return "{\"status\":\"ACCEPTED\"}";
        });
        assertFalse(first.replayed());
        assertEquals(1, sideEffects.get());

        var replay = store.execute("req-001", "{\"amount\":5000}", () -> {
            sideEffects.incrementAndGet();
            return "{\"status\":\"SHOULD_NOT_RUN\"}";
        });
        assertTrue(replay.replayed());
        assertEquals("{\"status\":\"ACCEPTED\"}", replay.responseBody());
        assertEquals(1, sideEffects.get());

        assertThrows(
                IllegalStateException.class,
                () -> store.execute("req-001", "{\"amount\":9999}", () -> "x")
        );
    }

    @Test
    void outboxRetriesAndMarksFailedAfterMaxAttempts() {
        OutboxPublisher publisher = new OutboxPublisher(2);
        publisher.enqueue("partner.events.v1", "agg-1", "{\"ok\":true}");

        assertEquals(0, publisher.publishPending((t, k, p) -> false));
        assertEquals(Status.PENDING, publisher.snapshot().get(0).status());

        assertEquals(0, publisher.publishPending((t, k, p) -> false));
        assertEquals(Status.FAILED, publisher.snapshot().get(0).status());
        assertEquals(2, publisher.snapshot().get(0).attempts());

        publisher.enqueue("partner.events.v1", "agg-2", "{\"ok\":true}");
        assertEquals(1, publisher.publishPending((t, k, p) -> true));
        assertEquals(Status.PUBLISHED, publisher.snapshot().get(1).status());
    }

    @Test
    void webhookSignerVerifiesConstantTimeAndComputesCappedBackoff() {
        String sig = WebhookSigner.signHex("partner-secret", "1760000000", "{\"id\":\"tx-1\"}");
        assertTrue(WebhookSigner.verify("partner-secret", "1760000000", "{\"id\":\"tx-1\"}", sig));
        assertFalse(WebhookSigner.verify("partner-secret", "1760000000", "{\"id\":\"tx-2\"}", sig));
        assertEquals(500L, WebhookSigner.backoffMillis(0, 500L, 10_000L));
        assertEquals(10_000L, WebhookSigner.backoffMillis(8, 500L, 10_000L));
    }
}
