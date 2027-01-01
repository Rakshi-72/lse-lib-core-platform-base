package com.lse.core.kernel;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** SHA-256 hex digest helper for idempotency request and payload fingerprinting. */
public final class PayloadHasher {

  private static final HexFormat UPPER_HEX = HexFormat.of().withUpperCase();

  private PayloadHasher() {}

  public static String sha256Hex(byte[] payload) {
    Objects.requireNonNull(payload, "payload must not be null");
    return HexFormat.of().formatHex(sha256().digest(payload));
  }

  public static String sha256Hex(String payload) {
    Objects.requireNonNull(payload, "payload must not be null");
    return sha256Hex(payload.getBytes(StandardCharsets.UTF_8));
  }

  /**
   * Computes a collision-free SHA-256 fingerprint combining a canonicalized raw URI query string
   * (without leading {@code ?}) and raw request body bytes using 32-bit big-endian length prefixes.
   */
  public static String requestFingerprint(String rawQuery, byte[] body) {
    Objects.requireNonNull(body, "body must not be null");
    byte[] queryBytes = canonicalizeQuery(rawQuery).getBytes(StandardCharsets.UTF_8);
    MessageDigest md = sha256();
    md.update(lengthPrefix(queryBytes.length));
    md.update(queryBytes);
    md.update(lengthPrefix(body.length));
    md.update(body);
    return HexFormat.of().formatHex(md.digest());
  }

  /**
   * Canonicalizes a raw URI query string (without leading {@code ?}) by ignoring empty segments,
   * preserving repeated parameters and {@code flag} vs {@code flag=} distinctions, normalizing
   * percent-encoding to uppercase RFC 3986 form (keeping literal {@code +} distinct from {@code
   * %20}), and sorting by decoded {@code (key, hasEquals, value)}.
   */
  public static String canonicalizeQuery(String rawQuery) {
    if (rawQuery == null || rawQuery.isEmpty()) {
      return "";
    }
    List<QueryParam> params = new ArrayList<>();
    for (String segment : rawQuery.split("&", -1)) {
      if (segment.isEmpty()) {
        continue;
      }
      int eq = segment.indexOf('=');
      if (eq < 0) {
        params.add(new QueryParam(decodePercent(segment), false, ""));
      } else {
        params.add(
            new QueryParam(
                decodePercent(segment.substring(0, eq)),
                true,
                decodePercent(segment.substring(eq + 1))));
      }
    }
    if (params.isEmpty()) {
      return "";
    }
    Collections.sort(params);
    StringBuilder out = new StringBuilder();
    for (int i = 0; i < params.size(); i++) {
      if (i > 0) {
        out.append('&');
      }
      QueryParam param = params.get(i);
      out.append(encodeUnreserved(param.key()));
      if (param.hasEquals()) {
        out.append('=').append(encodeUnreserved(param.value()));
      }
    }
    return out.toString();
  }

  private static byte[] lengthPrefix(int length) {
    return ByteBuffer.allocate(Integer.BYTES).putInt(length).array();
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 algorithm unavailable", e);
    }
  }

  private static String decodePercent(String component) {
    ByteArrayOutputStream out = new ByteArrayOutputStream(component.length());
    int i = 0;
    while (i < component.length()) {
      char ch = component.charAt(i);
      if (ch == '%') {
        if (i + 2 >= component.length()) {
          throw new IllegalArgumentException(
              "Truncated percent-encoding in query component: " + component);
        }
        int hi = Character.digit(component.charAt(i + 1), 16);
        int lo = Character.digit(component.charAt(i + 2), 16);
        if (hi < 0 || lo < 0) {
          throw new IllegalArgumentException(
              "Invalid percent-encoding in query component: " + component);
        }
        out.write((hi << 4) | lo);
        i += 3;
      } else {
        int cp = component.codePointAt(i);
        int charCount = Character.charCount(cp);
        out.writeBytes(component.substring(i, i + charCount).getBytes(StandardCharsets.UTF_8));
        i += charCount;
      }
    }
    return out.toString(StandardCharsets.UTF_8);
  }

  private static String encodeUnreserved(String value) {
    byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    StringBuilder out = new StringBuilder(bytes.length);
    for (byte b : bytes) {
      int u = b & 0xFF;
      if (isUnreserved(u)) {
        out.append((char) u);
      } else {
        out.append('%').append(UPPER_HEX.toHexDigits(b));
      }
    }
    return out.toString();
  }

  private static boolean isUnreserved(int b) {
    return (b >= 'A' && b <= 'Z')
        || (b >= 'a' && b <= 'z')
        || (b >= '0' && b <= '9')
        || b == '-'
        || b == '.'
        || b == '_'
        || b == '~';
  }

  private record QueryParam(String key, boolean hasEquals, String value)
      implements Comparable<QueryParam> {
    @Override
    public int compareTo(QueryParam other) {
      int byKey = key.compareTo(other.key);
      if (byKey != 0) {
        return byKey;
      }
      int byEq = Boolean.compare(hasEquals, other.hasEquals);
      if (byEq != 0) {
        return byEq;
      }
      return value.compareTo(other.value);
    }
  }
}
