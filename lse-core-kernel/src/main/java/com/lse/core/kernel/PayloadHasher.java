package com.lse.core.kernel;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/** SHA-256 hex digest helper for idempotency payload fingerprinting. */
public final class PayloadHasher {

  private PayloadHasher() {}

  public static String sha256Hex(byte[] payload) {
    Objects.requireNonNull(payload, "payload must not be null");
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(md.digest(payload));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 algorithm unavailable", e);
    }
  }

  public static String sha256Hex(String payload) {
    Objects.requireNonNull(payload, "payload must not be null");
    return sha256Hex(payload.getBytes(StandardCharsets.UTF_8));
  }
}
