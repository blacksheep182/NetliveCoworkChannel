package com.netlivecowork.channel.infra;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Verifies Substrate HMAC user JWTs (HS256/HS384/HS512), matching Cloud Agent's CloudAuthMiddleware.
 */
public final class SubstrateJwtVerifier {

    public record Claims(String surrogateId, String username, String role, long expiresAtEpochSeconds) {
        public String principalSubject() {
            return (username != null && !username.isBlank()) ? username : surrogateId;
        }

        public String principalRef() {
            return "user-" + principalSubject();
        }
    }

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private SubstrateJwtVerifier() {}

    public static String configuredSecret() {
        String value = System.getenv("CHANNEL_JWT_SECRET");
        if (value == null || value.isBlank()) {
            value = System.getenv("JWT_SECRET");
        }
        return value == null ? "" : value.trim();
    }

    public static Claims verify(String token) {
        return verify(token, configuredSecret(), Clock.systemUTC());
    }

    public static Claims verify(String token, String secret, Clock clock) {
        if (secret == null || secret.isBlank()) {
            throw new SecurityException("JWT secret is not configured");
        }
        if (token == null || token.isBlank()) {
            throw new SecurityException("JWT token is required");
        }
        String[] parts = token.trim().split("\\.", -1);
        if (parts.length != 3 || parts[0].isEmpty() || parts[1].isEmpty() || parts[2].isEmpty()) {
            throw new SecurityException("Invalid JWT format");
        }
        JsonNode header;
        JsonNode payload;
        byte[] presentedSig;
        try {
            header = MAPPER.readTree(new String(Base64.getUrlDecoder().decode(parts[0]), StandardCharsets.UTF_8));
            payload = MAPPER.readTree(new String(Base64.getUrlDecoder().decode(parts[1]), StandardCharsets.UTF_8));
            presentedSig = Base64.getUrlDecoder().decode(parts[2]);
        } catch (Exception e) {
            throw new SecurityException("Malformed JWT encoding");
        }
        String alg = header.path("alg").asText("");
        String macAlg = switch (alg) {
            case "HS256" -> "HmacSHA256";
            case "HS384" -> "HmacSHA384";
            case "HS512" -> "HmacSHA512";
            default -> throw new SecurityException("Unsupported JWT algorithm");
        };
        byte[] expectedSig;
        try {
            Mac mac = Mac.getInstance(macAlg);
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), macAlg));
            expectedSig = mac.doFinal((parts[0] + "." + parts[1]).getBytes(StandardCharsets.US_ASCII));
        } catch (Exception e) {
            throw new SecurityException("JWT signature verification failed");
        }
        if (!MessageDigest.isEqual(expectedSig, presentedSig)) {
            throw new SecurityException("Invalid JWT signature");
        }
        if (!payload.path("exp").isIntegralNumber()) {
            throw new SecurityException("JWT missing exp");
        }
        long exp = payload.path("exp").asLong();
        if (Instant.ofEpochSecond(exp).isBefore(clock.instant())) {
            throw new SecurityException("JWT expired");
        }
        String surrogate = payload.path("surrogate_id").asText("").trim();
        if (surrogate.isEmpty() || surrogate.indexOf('/') >= 0 || surrogate.indexOf('\\') >= 0 || surrogate.indexOf(':') >= 0) {
            throw new SecurityException("JWT missing valid surrogate_id");
        }
        String username = payload.path("username").asText("").trim();
        if (username.indexOf('/') >= 0 || username.indexOf('\\') >= 0 || username.indexOf(':') >= 0) {
            throw new SecurityException("JWT has invalid username");
        }
        String role = payload.path("role").asText("USER").trim();
        return new Claims(surrogate, username, role.isEmpty() ? "USER" : role, exp);
    }
}
