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
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReadQueryRequestSignatureVerifierTest {
    private static final String VALID_SECRET = "tpf-read-query-signing-secret-0123456789abcdef";
    private static final byte[] VALID_SECRET_BYTES = VALID_SECRET.getBytes(StandardCharsets.UTF_8);
    private static final Instant FIXED_NOW = Instant.parse("2026-12-25T19:00:00Z");
    private static final String NOW_TS = Long.toString(FIXED_NOW.getEpochSecond());
    private static final String PLATFORM_ID = "platform-region-1";

    @Test
    void buildsExactCanonicalStringAndVerifiesSignedGetAndPost() {
        String emptySha = ReadQueryRequestSignatureVerifier.sha256Hex(new byte[0]);
        assertEquals("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", emptySha);
        assertEquals(emptySha, ReadQueryRequestSignatureVerifier.sha256Hex(null));

        String canonical = ReadQueryRequestSignatureVerifier.canonicalString(
            "get", "/app/queries/list-items", "list-items", PLATFORM_ID, NOW_TS, emptySha);
        assertEquals(
            "v1-query\nGET\n/app/queries/list-items\nlist-items\n"
                + PLATFORM_ID + "\n" + NOW_TS + "\n" + emptySha,
            canonical);

        String getSig = ReadQueryRequestSignatureVerifier.sign(
            VALID_SECRET, "GET", "/app/queries/list-items", "list-items", PLATFORM_ID, NOW_TS, new byte[0]);
        assertTrue(ReadQueryRequestSignatureVerifier.hasValidSignatureFormat(getSig));
        assertTrue(ReadQueryRequestSignatureVerifier.verify(
            VALID_SECRET_BYTES,
            "GET",
            "/app/queries/list-items",
            "list-items",
            PLATFORM_ID,
            NOW_TS,
            getSig,
            new byte[0],
            Clock.fixed(FIXED_NOW, ZoneOffset.UTC),
            ReadQueryRequestSignatureVerifier.DEFAULT_MAX_CLOCK_SKEW_SECONDS));

        byte[] body = "{\"customerId\":\"c-42\",\"limit\":10}".getBytes(StandardCharsets.UTF_8);
        String postSig = ReadQueryRequestSignatureVerifier.sign(
            VALID_SECRET_BYTES, "POST", "/app/queries/search-orders", "search-orders", PLATFORM_ID, NOW_TS, body);
        assertTrue(ReadQueryRequestSignatureVerifier.verify(
            VALID_SECRET_BYTES,
            "POST",
            "/app/queries/search-orders",
            "search-orders",
            PLATFORM_ID,
            NOW_TS,
            postSig,
            body,
            FIXED_NOW.getEpochSecond(),
            300));
    }

    @Test
    void rejectsTamperingWrongKeyWrongMethodMismatchAndSkewBoundaries() {
        byte[] body = "{\"limit\":5}".getBytes(StandardCharsets.UTF_8);
        String path = "/app/queries/list-items";
        long now = FIXED_NOW.getEpochSecond();
        String sig = ReadQueryRequestSignatureVerifier.sign(
            VALID_SECRET, "POST", path, "list-items", PLATFORM_ID, NOW_TS, body);

        // Wrong secret
        byte[] otherSecret = "another-valid-secret-value-0123456789abcdef".getBytes(StandardCharsets.UTF_8);
        assertFalse(ReadQueryRequestSignatureVerifier.verify(
            otherSecret, "POST", path, "list-items", PLATFORM_ID, NOW_TS, sig, body, now, 300));

        // Tampered body
        assertFalse(ReadQueryRequestSignatureVerifier.verify(
            VALID_SECRET_BYTES, "POST", path, "list-items", PLATFORM_ID, NOW_TS, sig,
            "{\"limit\":6}".getBytes(StandardCharsets.UTF_8), now, 300));

        // Bad signature & uppercase hex signature rejected
        assertFalse(ReadQueryRequestSignatureVerifier.verify(
            VALID_SECRET_BYTES, "POST", path, "list-items", PLATFORM_ID, NOW_TS,
            "v1=" + "0".repeat(64), body, now, 300));
        assertFalse(ReadQueryRequestSignatureVerifier.verify(
            VALID_SECRET_BYTES, "POST", path, "list-items", PLATFORM_ID, NOW_TS,
            sig.toUpperCase(), body, now, 300));

        // Mismatched HTTP method and disallowed HTTP method
        assertFalse(ReadQueryRequestSignatureVerifier.verify(
            VALID_SECRET_BYTES, "GET", path, "list-items", PLATFORM_ID, NOW_TS, sig, body, now, 300));
        String delSig = ReadQueryRequestSignatureVerifier.sign(
            VALID_SECRET, "DELETE", path, "list-items", PLATFORM_ID, NOW_TS, body);
        assertFalse(ReadQueryRequestSignatureVerifier.verify(
            VALID_SECRET_BYTES, "DELETE", path, "list-items", PLATFORM_ID, NOW_TS, delSig, body, now, 300));

        // Mismatched queryId vs path
        assertFalse(ReadQueryRequestSignatureVerifier.verify(
            VALID_SECRET_BYTES, "POST", "/app/queries/other-query", "list-items", PLATFORM_ID, NOW_TS,
            sig, body, now, 300));

        // Clock skew boundaries: +-300s allowed, +-301s rejected
        String atMinus300 = Long.toString(now - 300);
        String atPlus300 = Long.toString(now + 300);
        String atMinus301 = Long.toString(now - 301);
        String atPlus301 = Long.toString(now + 301);

        assertTrue(ReadQueryRequestSignatureVerifier.verify(
            VALID_SECRET_BYTES, "POST", path, "list-items", PLATFORM_ID, atMinus300,
            ReadQueryRequestSignatureVerifier.sign(VALID_SECRET, "POST", path, "list-items", PLATFORM_ID, atMinus300, body),
            body, now, 300));
        assertTrue(ReadQueryRequestSignatureVerifier.verify(
            VALID_SECRET_BYTES, "POST", path, "list-items", PLATFORM_ID, atPlus300,
            ReadQueryRequestSignatureVerifier.sign(VALID_SECRET, "POST", path, "list-items", PLATFORM_ID, atPlus300, body),
            body, now, 300));
        assertFalse(ReadQueryRequestSignatureVerifier.verify(
            VALID_SECRET_BYTES, "POST", path, "list-items", PLATFORM_ID, atMinus301,
            ReadQueryRequestSignatureVerifier.sign(VALID_SECRET, "POST", path, "list-items", PLATFORM_ID, atMinus301, body),
            body, now, 300));
        assertFalse(ReadQueryRequestSignatureVerifier.verify(
            VALID_SECRET_BYTES, "POST", path, "list-items", PLATFORM_ID, atPlus301,
            ReadQueryRequestSignatureVerifier.sign(VALID_SECRET, "POST", path, "list-items", PLATFORM_ID, atPlus301, body),
            body, now, 300));

        // Non-numeric, negative, overflow, and negative skew window
        assertFalse(ReadQueryRequestSignatureVerifier.isTimestampWithinSkew("not-a-number", now, 300));
        assertFalse(ReadQueryRequestSignatureVerifier.isTimestampWithinSkew("-100", now, 300));
        assertFalse(ReadQueryRequestSignatureVerifier.isTimestampWithinSkew("9999999999999999999", now, 300));
        assertFalse(ReadQueryRequestSignatureVerifier.isTimestampWithinSkew("", now, 300));
        assertFalse(ReadQueryRequestSignatureVerifier.isTimestampWithinSkew(null, now, 300));
        assertFalse(ReadQueryRequestSignatureVerifier.isTimestampWithinSkew(NOW_TS, now, -1));
        assertTrue(ReadQueryRequestSignatureVerifier.isTimestampWithinSkew(
            Long.toString(Long.MAX_VALUE), Long.MAX_VALUE, 300));
        assertFalse(ReadQueryRequestSignatureVerifier.isTimestampWithinSkew("0", Long.MIN_VALUE, 300));
    }

    @Test
    void validatesSecretBoundsIdentifiersAndReadQueryPathsStrictly() {
        assertEquals(32, ReadQueryRequestSignatureVerifier.validateSecretBytes("a".repeat(32)).length);
        assertEquals(256, ReadQueryRequestSignatureVerifier.validateSecretBytes("z".repeat(256)).length);

        assertThrows(IllegalStateException.class, () -> ReadQueryRequestSignatureVerifier.validateSecretBytes((String) null));
        assertThrows(IllegalStateException.class, () -> ReadQueryRequestSignatureVerifier.validateSecretBytes((byte[]) null));
        assertThrows(IllegalStateException.class, () -> ReadQueryRequestSignatureVerifier.validateSecretBytes("a".repeat(31)));
        assertThrows(IllegalStateException.class, () -> ReadQueryRequestSignatureVerifier.validateSecretBytes("a".repeat(257)));
        IllegalStateException spaceErr = assertThrows(IllegalStateException.class,
            () -> ReadQueryRequestSignatureVerifier.validateSecretBytes("supersecret01234567890123456789 "));
        assertFalse(spaceErr.getMessage().contains("supersecret"), "Exception must never echo secret bytes");
        assertThrows(IllegalStateException.class, () -> ReadQueryRequestSignatureVerifier.validateSecretBytes("a".repeat(31) + "\n"));
        assertThrows(IllegalStateException.class, () -> ReadQueryRequestSignatureVerifier.validateSecretBytes("a".repeat(31) + "é"));

        assertTrue(ReadQueryRequestSignatureVerifier.isValidQueryId("ab"));
        assertTrue(ReadQueryRequestSignatureVerifier.isValidQueryId("list-items-2"));
        assertFalse(ReadQueryRequestSignatureVerifier.isValidQueryId("a"));
        assertFalse(ReadQueryRequestSignatureVerifier.isValidQueryId("A-bad"));
        assertFalse(ReadQueryRequestSignatureVerifier.isValidQueryId("bad_id"));
        assertFalse(ReadQueryRequestSignatureVerifier.isValidQueryId("1-digit-start"));
        assertFalse(ReadQueryRequestSignatureVerifier.isValidQueryId("a" + "b".repeat(64)));

        assertTrue(ReadQueryRequestSignatureVerifier.isValidPlatformId("p"));
        assertTrue(ReadQueryRequestSignatureVerifier.isValidPlatformId("region-1.host_a"));
        assertFalse(ReadQueryRequestSignatureVerifier.isValidPlatformId(""));
        assertFalse(ReadQueryRequestSignatureVerifier.isValidPlatformId("-bad"));
        assertFalse(ReadQueryRequestSignatureVerifier.isValidPlatformId("bad/slash"));

        assertTrue(ReadQueryRequestSignatureVerifier.isReadQueryPath("/app/queries/list-items"));
        assertFalse(ReadQueryRequestSignatureVerifier.isReadQueryPath("/app/queries"));
        assertFalse(ReadQueryRequestSignatureVerifier.isReadQueryPath("/app/queries/"));
        assertFalse(ReadQueryRequestSignatureVerifier.isReadQueryPath("/health"));
        assertFalse(ReadQueryRequestSignatureVerifier.isReadQueryPath("//app/queries/list-items"));
        assertFalse(ReadQueryRequestSignatureVerifier.isReadQueryPath("/app/queries/../admin"));
        assertFalse(ReadQueryRequestSignatureVerifier.isReadQueryPath("/app/queries/list%2Fitems"));
        assertFalse(ReadQueryRequestSignatureVerifier.isReadQueryPath("/app/queries/list\\items"));
        assertFalse(ReadQueryRequestSignatureVerifier.isReadQueryPath("/app/queries/list\nitems"));
    }
}
