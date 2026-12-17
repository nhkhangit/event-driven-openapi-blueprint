package com.geometal.openapi.webhook;

import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Signs and verifies partner webhook payloads with HMAC-SHA256 and constant-time comparison.
 */
public final class WebhookSigner {

    private static final String HMAC_SHA256 = "HmacSHA256";

    private WebhookSigner() {}

    public static String signHex(String secret, String timestamp, String body) {
        String signedPayload = timestamp + "." + body;
        try {
            Mac mac = Mac.getInstance(HMAC_SHA256);
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), HMAC_SHA256));
            byte[] raw = mac.doFinal(signedPayload.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(raw);
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("HMAC signing failure", e);
        }
    }

    public static boolean verify(String secret, String timestamp, String body, String signatureHex) {
        if (signatureHex == null || signatureHex.isBlank()) {
            return false;
        }
        String expected = signHex(secret, timestamp, body);
        return MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8),
                signatureHex.trim().toLowerCase().getBytes(StandardCharsets.UTF_8)
        );
    }

    public static long backoffMillis(int attempt, long baseMillis, long capMillis) {
        int exp = Math.max(0, Math.min(attempt, 16));
        long raw = baseMillis * (1L << exp);
        return Math.min(raw, capMillis);
    }
}
