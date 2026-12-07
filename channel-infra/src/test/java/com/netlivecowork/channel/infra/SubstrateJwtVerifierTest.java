package com.netlivecowork.channel.infra;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;

class SubstrateJwtVerifierTest {

    private static final String SECRET = "test-substrate-jwt-secret-key-32bytes!!";
    private static final Clock FIXED = Clock.fixed(Instant.parse("2026-12-07T10:00:00Z"), ZoneOffset.UTC);

    private static String sign(String headerJson, String payloadJson, String secret, String macAlg) throws Exception {
        var enc = Base64.getUrlEncoder().withoutPadding();
        String head = enc.encodeToString(headerJson.getBytes(StandardCharsets.UTF_8));
        String body = enc.encodeToString(payloadJson.getBytes(StandardCharsets.UTF_8));
        Mac mac = Mac.getInstance(macAlg);
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), macAlg));
        String sig = enc.encodeToString(mac.doFinal((head + "." + body).getBytes(StandardCharsets.US_ASCII)));
        return head + "." + body + "." + sig;
    }

    @Test
    void verifiesValidHs256JwtAndMapsPrincipal() throws Exception {
        long exp = FIXED.instant().plusSeconds(3600).getEpochSecond();
        String token = sign("{\"alg\":\"HS256\",\"typ\":\"JWT\"}",
            "{\"surrogate_id\":\"sur-123\",\"username\":\"n00972691\",\"role\":\"USER\",\"exp\":" + exp + "}",
            SECRET, "HmacSHA256");
        var claims = SubstrateJwtVerifier.verify(token, SECRET, FIXED);
        assertEquals("sur-123", claims.surrogateId());
        assertEquals("n00972691", claims.username());
        assertEquals("n00972691", claims.principalSubject());
        assertEquals("user-n00972691", claims.principalRef());
    }

    @Test
    void rejectsExpiredOrWrongSignatureOrAlgNone() throws Exception {
        long past = FIXED.instant().minusSeconds(10).getEpochSecond();
        String expired = sign("{\"alg\":\"HS256\"}",
            "{\"surrogate_id\":\"sur-123\",\"username\":\"n00972691\",\"exp\":" + past + "}",
            SECRET, "HmacSHA256");
        assertThrows(SecurityException.class, () -> SubstrateJwtVerifier.verify(expired, SECRET, FIXED));

        long future = FIXED.instant().plusSeconds(60).getEpochSecond();
        String wrongSig = sign("{\"alg\":\"HS256\"}",
            "{\"surrogate_id\":\"sur-123\",\"username\":\"n00972691\",\"exp\":" + future + "}",
            "wrong-secret-key-0000000000000000000", "HmacSHA256");
        assertThrows(SecurityException.class, () -> SubstrateJwtVerifier.verify(wrongSig, SECRET, FIXED));

        String algNone = sign("{\"alg\":\"none\"}",
            "{\"surrogate_id\":\"sur-123\",\"exp\":" + future + "}",
            SECRET, "HmacSHA256");
        assertThrows(SecurityException.class, () -> SubstrateJwtVerifier.verify(algNone, SECRET, FIXED));
    }
}
