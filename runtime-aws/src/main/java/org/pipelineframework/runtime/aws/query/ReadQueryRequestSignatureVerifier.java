/*
 * Copyright (c) 2023-2026 Mariano Barcia
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.pipelineframework.runtime.aws.query;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Pure zero-I/O {@code v1-query} HMAC-SHA256 request verifier and signer for hosted AWS
 * read-only query endpoints.
 *
 * <p>Canonical string format:
 * <pre>
 * v1-query\n&lt;UPPER_METHOD&gt;\n&lt;SYNTHESIZED_PATH&gt;\n&lt;QUERY_ID&gt;\n&lt;PLATFORM_ID&gt;\n&lt;TIMESTAMP&gt;\n&lt;BODY_SHA256_HEX&gt;
 * </pre>
 *
 * <p>Never logs or includes secret material or expected MAC values in exceptions.
 */
public final class ReadQueryRequestSignatureVerifier {
    public static final String PLATFORM_ID_HEADER = "X-TPF-Platform-Id";
    public static final String TIMESTAMP_HEADER = "X-TPF-Timestamp";
    public static final String QUERY_ID_HEADER = "X-TPF-Query-Id";
    public static final String SIGNATURE_HEADER = "X-TPF-Query-Signature";

    public static final String PATH_PREFIX = "/app/queries/";
    public static final long DEFAULT_MAX_CLOCK_SKEW_SECONDS = 300L;
    public static final int MAX_REQUEST_BODY_BYTES = 16 * 1024;
    public static final int MIN_SECRET_BYTES = 32;
    public static final int MAX_SECRET_BYTES = 256;

    public static final Pattern QUERY_ID_PATTERN = Pattern.compile("^[a-z][a-z0-9-]{1,63}$");
    public static final Pattern PLATFORM_ID_PATTERN = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$");
    private static final Pattern TIMESTAMP_PATTERN = Pattern.compile("^[0-9]{1,19}$");
    private static final Pattern SIGNATURE_PATTERN = Pattern.compile("^v1=([0-9a-f]{64})$");
    private static final HexFormat LOWER_HEX = HexFormat.of();

    private ReadQueryRequestSignatureVerifier() {
    }

    /**
     * Validates that a secret string encodes to 32..256 printable non-whitespace ASCII bytes
     * ({@code 0x21..0x7E}).
     *
     * @param secret signing secret string
     * @return defensive copy of validated secret bytes
     * @throws IllegalStateException when null, out of bounds, or containing non-printable/whitespace bytes
     */
    public static byte[] validateSecretBytes(String secret) {
        if (secret == null) {
            throw new IllegalStateException("Query signing secret must not be null");
        }
        return validateSecretBytes(secret.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Validates that secret bytes are 32..256 printable non-whitespace ASCII bytes ({@code 0x21..0x7E}).
     *
     * @param secretBytes signing secret bytes
     * @return defensive copy of validated secret bytes
     * @throws IllegalStateException when null, out of bounds, or containing non-printable/whitespace bytes
     */
    public static byte[] validateSecretBytes(byte[] secretBytes) {
        if (secretBytes == null) {
            throw new IllegalStateException("Query signing secret must not be null");
        }
        if (secretBytes.length < MIN_SECRET_BYTES || secretBytes.length > MAX_SECRET_BYTES) {
            throw new IllegalStateException(
                "Query signing secret length out of bounds (expected 32..256 ASCII bytes)");
        }
        for (byte b : secretBytes) {
            if (b < 0x21 || b > 0x7E) {
                throw new IllegalStateException(
                    "Query signing secret must contain printable non-whitespace ASCII bytes");
            }
        }
        return secretBytes.clone();
    }

    /**
     * Checks whether {@code queryId} matches {@link #QUERY_ID_PATTERN}.
     */
    public static boolean isValidQueryId(String queryId) {
        return queryId != null && QUERY_ID_PATTERN.matcher(queryId).matches();
    }

    /**
     * Checks whether {@code platformId} matches {@link #PLATFORM_ID_PATTERN}.
     */
    public static boolean isValidPlatformId(String platformId) {
        return platformId != null && PLATFORM_ID_PATTERN.matcher(platformId).matches();
    }

    /**
     * Checks whether the HTTP method is permitted for read-query requests ({@code GET} or {@code POST}).
     */
    public static boolean isAllowedMethod(String method) {
        if (method == null) {
            return false;
        }
        String normalized = method.trim().toUpperCase(Locale.ROOT);
        return "GET".equals(normalized) || "POST".equals(normalized);
    }

    /**
     * Returns {@code true} only for clean paths under {@code /app/queries/<non-empty>} containing
     * no percent-encoding, dot-segments, double slashes, backslashes, or ISO control characters.
     */
    public static boolean isReadQueryPath(String rawPath) {
        if (rawPath == null
            || !rawPath.startsWith(PATH_PREFIX)
            || rawPath.length() <= PATH_PREFIX.length()) {
            return false;
        }
        if (rawPath.contains("..")
            || rawPath.contains("//")
            || rawPath.indexOf('\\') >= 0
            || rawPath.indexOf('%') >= 0) {
            return false;
        }
        for (int i = 0; i < rawPath.length(); i++) {
            if (Character.isISOControl(rawPath.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Computes lowercase hexadecimal SHA-256 of the raw request body (empty byte array when {@code null}).
     */
    public static String sha256Hex(byte[] rawBody) {
        byte[] payload = rawBody == null ? new byte[0] : rawBody;
        try {
            return LOWER_HEX.formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 unavailable", unavailable);
        }
    }

    /**
     * Builds the canonical {@code v1-query} signing string.
     */
    public static String canonicalString(
        String method,
        String synthesizedPath,
        String queryId,
        String platformId,
        String timestamp,
        String bodySha256Hex) {
        String normalizedMethod = method == null ? "" : method.trim().toUpperCase(Locale.ROOT);
        return "v1-query\n"
            + normalizedMethod + "\n"
            + synthesizedPath + "\n"
            + queryId + "\n"
            + platformId + "\n"
            + timestamp + "\n"
            + bodySha256Hex;
    }

    /**
     * Computes a {@code v1=<64-lowercase-hex>} HMAC-SHA256 signature for the given request fields.
     */
    public static String sign(
        String secret,
        String method,
        String synthesizedPath,
        String queryId,
        String platformId,
        String timestamp,
        byte[] rawBody) {
        return sign(validateSecretBytes(secret), method, synthesizedPath, queryId, platformId, timestamp, rawBody);
    }

    /**
     * Computes a {@code v1=<64-lowercase-hex>} HMAC-SHA256 signature for the given request fields.
     */
    public static String sign(
        byte[] secretBytes,
        String method,
        String synthesizedPath,
        String queryId,
        String platformId,
        String timestamp,
        byte[] rawBody) {
        byte[] validatedSecret = validateSecretBytes(secretBytes);
        String canonical = canonicalString(
            method, synthesizedPath, queryId, platformId, timestamp, sha256Hex(rawBody));
        byte[] mac = hmacSha256(validatedSecret, canonical.getBytes(StandardCharsets.UTF_8));
        return "v1=" + LOWER_HEX.formatHex(mac);
    }

    /**
     * Checks whether a decimal epoch-second timestamp string falls within {@code +-maxClockSkewSeconds}
     * of {@code nowEpochSeconds}.
     */
    public static boolean isTimestampWithinSkew(
        String timestampHeader, long nowEpochSeconds, long maxClockSkewSeconds) {
        if (maxClockSkewSeconds < 0
            || timestampHeader == null
            || !TIMESTAMP_PATTERN.matcher(timestampHeader).matches()) {
            return false;
        }
        final long epochSeconds;
        try {
            epochSeconds = Long.parseLong(timestampHeader);
        } catch (NumberFormatException overflow) {
            return false;
        }
        long minAllowed = nowEpochSeconds < Long.MIN_VALUE + maxClockSkewSeconds
            ? Long.MIN_VALUE : nowEpochSeconds - maxClockSkewSeconds;
        long maxAllowed = nowEpochSeconds > Long.MAX_VALUE - maxClockSkewSeconds
            ? Long.MAX_VALUE : nowEpochSeconds + maxClockSkewSeconds;
        return epochSeconds >= minAllowed && epochSeconds <= maxAllowed;
    }

    /**
     * Checks whether a signature header matches {@code ^v1=[0-9a-f]{64}$}.
     */
    public static boolean hasValidSignatureFormat(String signatureHeader) {
        return signatureHeader != null && SIGNATURE_PATTERN.matcher(signatureHeader).matches();
    }

    /**
     * Verifies a {@code v1-query} request signature using the supplied {@link Clock}.
     */
    public static boolean verify(
        byte[] secretBytes,
        String method,
        String normalizedPath,
        String queryIdHeader,
        String platformIdHeader,
        String timestampHeader,
        String signatureHeader,
        byte[] rawBody,
        Clock clock,
        long maxClockSkewSeconds) {
        Objects.requireNonNull(clock, "clock");
        return verify(
            secretBytes,
            method,
            normalizedPath,
            queryIdHeader,
            platformIdHeader,
            timestampHeader,
            signatureHeader,
            rawBody,
            clock.instant().getEpochSecond(),
            maxClockSkewSeconds);
    }

    /**
     * Verifies a {@code v1-query} request signature in constant time.
     */
    public static boolean verify(
        byte[] secretBytes,
        String method,
        String normalizedPath,
        String queryIdHeader,
        String platformIdHeader,
        String timestampHeader,
        String signatureHeader,
        byte[] rawBody,
        long nowEpochSeconds,
        long maxClockSkewSeconds) {
        if (secretBytes == null || !isAllowedMethod(method)) {
            return false;
        }
        if (!isValidQueryId(queryIdHeader) || !isValidPlatformId(platformIdHeader)) {
            return false;
        }
        String expectedPath = PATH_PREFIX + queryIdHeader;
        if (!expectedPath.equals(normalizedPath)) {
            return false;
        }
        if (!isTimestampWithinSkew(timestampHeader, nowEpochSeconds, maxClockSkewSeconds)) {
            return false;
        }
        if (signatureHeader == null) {
            return false;
        }
        Matcher matcher = SIGNATURE_PATTERN.matcher(signatureHeader);
        if (!matcher.matches()) {
            return false;
        }
        final byte[] validatedSecret;
        try {
            validatedSecret = validateSecretBytes(secretBytes);
        } catch (IllegalStateException invalidSecret) {
            return false;
        }
        byte[] providedMac = LOWER_HEX.parseHex(matcher.group(1));
        String normalizedMethod = method.trim().toUpperCase(Locale.ROOT);
        String canonical = canonicalString(
            normalizedMethod,
            expectedPath,
            queryIdHeader,
            platformIdHeader,
            timestampHeader,
            sha256Hex(rawBody));
        byte[] expectedMac = hmacSha256(validatedSecret, canonical.getBytes(StandardCharsets.UTF_8));
        return MessageDigest.isEqual(expectedMac, providedMac);
    }

    private static byte[] hmacSha256(byte[] secretBytes, byte[] messageBytes) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secretBytes, "HmacSHA256"));
            return mac.doFinal(messageBytes);
        } catch (GeneralSecurityException unavailable) {
            throw new IllegalStateException("HmacSHA256 unavailable", unavailable);
        }
    }
}
