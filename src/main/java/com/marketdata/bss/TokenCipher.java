package com.marketdata.bss;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.UUID;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.stereotype.Component;

@Component
final class TokenCipher {
    private static final byte FORMAT = 1;
    private static final int NONCE_LENGTH = 12;

    private final SecureRandom random = new SecureRandom();
    private final SecretKeySpec key;
    private final String scope;

    TokenCipher(BrokerSettings settings) {
        key = new SecretKeySpec(Base64.getDecoder().decode(settings.encryptionKey()), "AES");
        var identity = settings.scope();
        scope = String.join(":", identity.owner(), identity.provider(), identity.account(), identity.application(),
                settings.apiKey());
    }

    byte[] seal(String token, long generation, UUID sessionId) {
        byte[] nonce = new byte[NONCE_LENGTH];
        random.nextBytes(nonce);
        try {
            byte[] encrypted = cipher(Cipher.ENCRYPT_MODE, nonce, generation, sessionId)
                    .doFinal(token.getBytes(StandardCharsets.US_ASCII));
            return ByteBuffer.allocate(1 + nonce.length + encrypted.length).put(FORMAT).put(nonce).put(encrypted).array();
        } catch (GeneralSecurityException failure) {
            throw new IllegalStateException("Token encryption failed");
        }
    }

    String open(byte[] envelope, long generation, UUID sessionId) {
        if (envelope == null || envelope.length < 1 + NONCE_LENGTH + 16 + 1 || envelope[0] != FORMAT) {
            throw new CorruptToken();
        }
        var bytes = ByteBuffer.wrap(envelope, 1, envelope.length - 1);
        byte[] nonce = new byte[NONCE_LENGTH];
        bytes.get(nonce);
        try {
            var plaintext = cipher(Cipher.DECRYPT_MODE, nonce, generation, sessionId).doFinal(bytes.array(),
                    bytes.position(), bytes.remaining());
            return new String(plaintext, StandardCharsets.US_ASCII);
        } catch (GeneralSecurityException failure) {
            throw new CorruptToken();
        }
    }

    private Cipher cipher(int mode, byte[] nonce, long generation, UUID sessionId) throws GeneralSecurityException {
        var cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(mode, key, new GCMParameterSpec(128, nonce));
        cipher.updateAAD((scope + ":" + generation + ":" + sessionId).getBytes(StandardCharsets.US_ASCII));
        return cipher;
    }

    static final class CorruptToken extends RuntimeException {
        CorruptToken() {
            super("Stored session credential could not be authenticated");
        }
    }
}
