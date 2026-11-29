package com.netlivecowork.channel.l2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Base64;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SecretBoxTest {

    private static byte[] key(byte fill) {
        byte[] bytes = new byte[32];
        java.util.Arrays.fill(bytes, fill);
        return bytes;
    }

    @Test
    void supportsAadBindingKeyRotationAndRejectsTruncatedCiphertext() {
        SecretBox v1 = new SecretBox(key((byte) 1), "k1");
        String sealed = v1.encrypt("my-secret-token", "entry-1:bot_token:k1");
        assertEquals("my-secret-token", v1.decrypt(sealed, "k1", "entry-1:bot_token:k1"));

        // Tampered or mismatched AAD must fail GCM verification.
        assertThrows(IllegalStateException.class, () -> v1.decrypt(sealed, "k1", "entry-2:bot_token:k1"));

        // Rotated key box can decrypt k1 ciphertexts while encrypting new ones under k2.
        SecretBox v2 = new SecretBox(key((byte) 2), "k2", Map.of("k1", key((byte) 1)));
        assertEquals("my-secret-token", v2.decrypt(sealed, "k1", "entry-1:bot_token:k1"));
        String sealedV2 = v2.encrypt("rotated-secret", "entry-1:bot_token:k2");
        assertEquals("rotated-secret", v2.decrypt(sealedV2, "k2", "entry-1:bot_token:k2"));

        // Truncated ciphertext throws IllegalStateException rather than ArrayIndexOutOfBoundsException.
        String truncated = Base64.getEncoder().encodeToString(new byte[5]);
        assertThrows(IllegalStateException.class, () -> v2.decrypt(truncated, "k2"));
    }
}
