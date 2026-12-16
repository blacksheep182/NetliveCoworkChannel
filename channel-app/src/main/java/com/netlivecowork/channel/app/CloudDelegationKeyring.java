package com.netlivecowork.channel.app;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.infra.SubstrateJwtVerifier;
import com.netlivecowork.channel.l3.ProtocolJson;
import com.netlivecowork.channel.l3.ServiceCredentialResolver;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.*;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** Ordered HS256 keyring supporting zero-downtime kid rotation for cloud Channel JWS delegation and hints. */
final class CloudDelegationKeyring {
    static final String DELEGATION_TYP = "nlc-channel-v1", DELEGATION_ISS = "netlivecowork-channel";
    static final String HINT_TYP = "nlc-channel-hint-v1", HINT_ISS = "netlivecowork-cloud";
    private final String activeKid;
    private final byte[] activeSecret;
    private final Map<String, byte[]> keys;

    private CloudDelegationKeyring(Map<String, byte[]> ordered) {
        var first = ordered.entrySet().iterator().next();
        this.activeKid = first.getKey();
        this.activeSecret = first.getValue();
        this.keys = Map.copyOf(ordered);
    }

    static CloudDelegationKeyring parse(String rawKeys, String fallbackSecret, String forbiddenJwtSecret) {
        String forbidden = forbiddenJwtSecret == null ? "" : forbiddenJwtSecret.trim();
        String raw = rawKeys == null ? "" : rawKeys.trim();
        Map<String, byte[]> out = new LinkedHashMap<>();
        if (!raw.isEmpty()) {
            if (raw.indexOf(':') < 0 && raw.indexOf(',') < 0) addKey(out, "default", raw, forbidden);
            else for (String entry : raw.split(",", -1)) {
                String item = entry.trim();
                int colon = item.indexOf(':');
                if (item.isEmpty() || colon <= 0 || colon == item.length() - 1)
                    throw new IllegalArgumentException("NLC_CHANNEL_DELEGATION_KEYS entries must have 'kid:secret' format");
                addKey(out, item.substring(0, colon).trim(), item.substring(colon + 1).trim(), forbidden);
            }
            return new CloudDelegationKeyring(out);
        }
        String fb = fallbackSecret == null ? "" : fallbackSecret.trim();
        if (fb.isEmpty()) return null;
        addKey(out, "default", fb, forbidden);
        return new CloudDelegationKeyring(out);
    }

    static CloudDelegationKeyring resolve(ServiceCredentialResolver creds) {
        if (creds == null) return null;
        String raw = tryGet(creds, "env:NLC_CHANNEL_DELEGATION_KEYS");
        return parse(raw, raw == null ? tryGet(creds, "env:NLC_CHANNEL_DELEGATION_SECRET") : null,
            SubstrateJwtVerifier.configuredSecret());
    }

    private static String tryGet(ServiceCredentialResolver creds, String ref) {
        try { String v = creds.resolve(ref); return v == null || v.isBlank() ? null : v.trim(); }
        catch (RuntimeException ignored) { return null; }
    }

    private static void addKey(Map<String, byte[]> out, String kid, String secret, String forbidden) {
        if (kid == null || !kid.matches("[A-Za-z0-9._-]{1,64}") || out.containsKey(kid))
            throw new IllegalArgumentException("Invalid or duplicate cloud delegation key id");
        byte[] raw = secret.getBytes(StandardCharsets.UTF_8);
        if (raw.length < 32) throw new IllegalArgumentException("Cloud delegation key must be at least 32 bytes");
        if (!forbidden.isEmpty() && secret.equals(forbidden))
            throw new IllegalArgumentException("Cloud delegation key must be distinct from JWT_SECRET");
        out.put(kid, raw);
    }

    String activeKid() { return activeKid; }

    String signJws(ObjectNode payload, String typ) {
        String head = b64(ProtocolJson.canonical(Json.obj().put("alg", "HS256").put("kid", activeKid).put("typ", typ)));
        String body = b64(ProtocolJson.canonical(payload));
        return head + "." + body + "." + b64(hmac(activeSecret, head + "." + body));
    }

    void verifyHint(String token, String serviceRef, String sessionId, String kind, Clock clock) {
        if (token == null || token.isBlank() || token.length() > 4096) throw auth("Cloud hint signature is required");
        String[] parts = token.trim().split("\\.", -1);
        if (parts.length != 3 || parts[0].isEmpty() || parts[1].isEmpty() || parts[2].isEmpty()) throw auth("Malformed hint JWS");
        JsonNode header, claims; byte[] sig;
        try {
            header = Json.read(new String(Base64.getUrlDecoder().decode(parts[0]), StandardCharsets.UTF_8));
            claims = Json.read(new String(Base64.getUrlDecoder().decode(parts[1]), StandardCharsets.UTF_8));
            sig = Base64.getUrlDecoder().decode(parts[2]);
        } catch (RuntimeException e) { throw auth("Malformed hint JWS encoding"); }
        byte[] secret = keys.get(header.path("kid").asText(""));
        if (!"HS256".equals(header.path("alg").asText("")) || !HINT_TYP.equals(header.path("typ").asText(""))
                || secret == null || !MessageDigest.isEqual(hmac(secret, parts[0] + "." + parts[1]), sig))
            throw auth("Invalid cloud hint signature");
        long now = clock.instant().getEpochSecond(), exp = claims.path("exp").asLong(0), iat = claims.path("iat").asLong(0);
        if (!HINT_ISS.equals(claims.path("iss").asText("")) || !claims.path("exp").isIntegralNumber()
                || !claims.path("iat").isIntegralNumber() || exp <= now || exp - now > 120 || iat > now + 10
                || !serviceRef.equals(claims.path("service_ref").asText(""))
                || !sessionId.equals(claims.path("session_id").asText(""))
                || !kind.equals(claims.path("kind").asText("")))
            throw auth("Invalid or expired cloud wakeup hint");
    }

    private static byte[] hmac(byte[] secret, String input) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret, "HmacSHA256"));
            return mac.doFinal(input.getBytes(StandardCharsets.US_ASCII));
        } catch (Exception e) { throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "HMAC-SHA256 unavailable"); }
    }

    private static String b64(String utf8) { return b64(utf8.getBytes(StandardCharsets.UTF_8)); }
    private static String b64(byte[] bytes) { return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes); }
    private static ChannelContractException auth(String msg) { return new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, msg); }
}
