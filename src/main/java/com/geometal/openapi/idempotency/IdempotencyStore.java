package com.geometal.openapi.idempotency;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Thread-safe idempotency store guarding OpenAPI write endpoints against duplicate retries.
 */
public final class IdempotencyStore {

    public record CachedEntry(String requestHash, String responseBody, boolean replayed) {}

    private final ConcurrentHashMap<String, CachedEntry> entries = new ConcurrentHashMap<>();

    public CachedEntry execute(String idempotencyKey, String canonicalPayload, Supplier<String> action) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            throw new IllegalArgumentException("Idempotency-Key must not be blank");
        }
        String payloadHash = sha256Hex(Objects.requireNonNull(canonicalPayload, "payload required"));

        CachedEntry existing = entries.get(idempotencyKey);
        if (existing != null) {
            if (!existing.requestHash().equals(payloadHash)) {
                throw new IllegalStateException("Idempotency-Key reused with mismatched payload");
            }
            return new CachedEntry(existing.requestHash(), existing.responseBody(), true);
        }

        String computed = action.get();
        CachedEntry created = new CachedEntry(payloadHash, computed, false);
        CachedEntry race = entries.putIfAbsent(idempotencyKey, created);
        if (race != null) {
            if (!race.requestHash().equals(payloadHash)) {
                throw new IllegalStateException("Idempotency-Key reused with mismatched payload");
            }
            return new CachedEntry(race.requestHash(), race.responseBody(), true);
        }
        return created;
    }

    static String sha256Hex(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
