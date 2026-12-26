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

package org.pipelineframework.aws.durable;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import jakarta.inject.Inject;

import io.quarkus.test.QuarkusExtensionTest;
import io.quarkus.test.common.http.TestHTTPResource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Isolated;
import org.pipelineframework.config.PipelineHostConfig;
import org.pipelineframework.runtime.aws.query.AwsReadQueryRequestGuardFilter;
import org.pipelineframework.runtime.aws.query.ReadQueryRequestSignatureVerifier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies end-to-end Quarkus HTTP enforcement of {@link AwsReadQueryRequestGuardFilter} when
 * {@code pipeline.host.read-only=true} and version-pinned SSM query signing parameters are bound.
 */
@Isolated
class AwsReadQueryRequestGuardActiveHttpTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Instant FIXED_NOW = Instant.parse("2026-12-25T20:00:00Z");
    private static final String NOW_TS = Long.toString(FIXED_NOW.getEpochSecond());
    private static final String PLATFORM_ID = "platform-region-1";
    private static final String SECRET = ReadQueryGuardHttpFixture.QUERY_SIGNING_SECRET;

    private static final String STUB_MARKER_PROPERTY = "tpf.test.read-query-guard.ssm-stub-endpoint";
    private static final String ORIGINAL_SSM_ENDPOINT = System.getProperty("aws.endpointUrlSsm");
    private static final String ORIGINAL_REGION = System.getProperty("aws.region");
    private static final String ORIGINAL_ACCESS_KEY = System.getProperty("aws.accessKeyId");
    private static final String ORIGINAL_SECRET_KEY = System.getProperty("aws.secretAccessKey");
    private static final ReadQueryGuardHttpFixture.LoopbackSsmStub SSM_STUB = startSsmStub();

    @RegisterExtension
    static final QuarkusExtensionTest APPLICATION = ReadQueryGuardHttpFixture.baseApplication()
        .overrideConfigKey("pipeline.host.read-only", "true")
        .overrideConfigKey("tpf.aws.query-signing.parameter-arn", ReadQueryGuardHttpFixture.QUERY_SIGNING_ARN)
        .overrideConfigKey("tpf.aws.query-signing.parameter-version",
            Long.toString(ReadQueryGuardHttpFixture.QUERY_SIGNING_VERSION));

    @TestHTTPResource("/")
    URI baseUri;

    @Inject
    AwsReadQueryRequestGuardFilter filter;

    @Inject
    PipelineHostConfig hostConfig;

    private static ReadQueryGuardHttpFixture.LoopbackSsmStub startSsmStub() {
        String existingMarker = System.getProperty(STUB_MARKER_PROPERTY);
        if (existingMarker != null && existingMarker.equals(ORIGINAL_SSM_ENDPOINT)) {
            return null;
        }
        var stub = ReadQueryGuardHttpFixture.LoopbackSsmStub.start();
        System.setProperty(STUB_MARKER_PROPERTY, stub.endpointUrl());
        System.setProperty("aws.endpointUrlSsm", stub.endpointUrl());
        System.setProperty("aws.region", "us-east-1");
        System.setProperty("aws.accessKeyId", "test-access-key");
        System.setProperty("aws.secretAccessKey", "test-secret-key");
        return stub;
    }

    @AfterAll
    static void tearDownSsmStub() {
        if (SSM_STUB != null) {
            SSM_STUB.close();
            System.clearProperty(STUB_MARKER_PROPERTY);
            restoreProperty("aws.endpointUrlSsm", ORIGINAL_SSM_ENDPOINT);
            restoreProperty("aws.region", ORIGINAL_REGION);
            restoreProperty("aws.accessKeyId", ORIGINAL_ACCESS_KEY);
            restoreProperty("aws.secretAccessKey", ORIGINAL_SECRET_KEY);
        }
    }

    private static void restoreProperty(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }

    @BeforeEach
    void setUp() {
        filter.useClock(Clock.fixed(FIXED_NOW, ZoneOffset.UTC));
    }

    @AfterEach
    void tearDown() {
        filter.resetClock();
    }

    @Test
    void allowsValidSignedGetBlockingPostReactiveUniPostAndExact16KbBody() throws Exception {
        assertTrue(hostConfig.readOnly());
        assertTrue(hostConfig.readQuery().guardEnabled());
        assertTrue(filter.isActive());

        try (HttpClient client = HttpClient.newHttpClient()) {
            // Signed GET with query params (canonical path omits query string)
            String getSig = ReadQueryRequestSignatureVerifier.sign(
                SECRET, "GET", "/app/queries/list-items", "list-items", PLATFORM_ID, NOW_TS, new byte[0]);
            var getResp = client.send(
                HttpRequest.newBuilder(uri("/app/queries/list-items?limit=5&status=PAID"))
                    .timeout(TIMEOUT)
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "list-items")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, getSig)
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(200, getResp.statusCode());
            assertTrue(getResp.body().contains("\"queryId\":\"list-items\""));
            assertTrue(getResp.body().contains("\"limit\":5"));
            assertTrue(getResp.body().contains("\"status\":\"PAID\""));

            // Signed POST to blocking JSON endpoint
            byte[] postBody = "{\"customerId\":\"cust_99\",\"limit\":25,\"pad\":\"ok\"}"
                .getBytes(StandardCharsets.UTF_8);
            String postSig = ReadQueryRequestSignatureVerifier.sign(
                SECRET, "POST", "/app/queries/search-orders", "search-orders", PLATFORM_ID, NOW_TS, postBody);
            var postResp = client.send(
                HttpRequest.newBuilder(uri("/app/queries/search-orders"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "search-orders")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, postSig)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(postBody))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(200, postResp.statusCode());
            assertTrue(postResp.body().contains("\"customerId\":\"cust_99\""));
            assertTrue(postResp.body().contains("\"limit\":25"));
            assertTrue(postResp.body().contains("\"padLength\":2"));

            // Signed POST to reactive Uni<...> JSON endpoint (IO-thread offload)
            byte[] reactiveBody = "{\"customerId\":\"cust_uni\",\"limit\":9}"
                .getBytes(StandardCharsets.UTF_8);
            String reactiveSig = ReadQueryRequestSignatureVerifier.sign(
                SECRET, "POST", "/app/queries/reactive-search", "reactive-search", PLATFORM_ID, NOW_TS, reactiveBody);
            var reactiveResp = client.send(
                HttpRequest.newBuilder(uri("/app/queries/reactive-search"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "reactive-search")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, reactiveSig)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(reactiveBody))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(200, reactiveResp.statusCode());
            assertTrue(reactiveResp.body().contains("\"queryId\":\"reactive-search\""));
            assertTrue(reactiveResp.body().contains("\"customerId\":\"cust_uni\""));
            assertTrue(reactiveResp.body().contains("\"limit\":9"));

            // Exact 16,384 byte body succeeds
            String prefix = "{\"customerId\":\"c\",\"limit\":1,\"pad\":\"";
            String suffix = "\"}";
            int padLen = ReadQueryRequestSignatureVerifier.MAX_REQUEST_BODY_BYTES - prefix.length() - suffix.length();
            byte[] maxBody = (prefix + "a".repeat(padLen) + suffix).getBytes(StandardCharsets.UTF_8);
            assertEquals(ReadQueryRequestSignatureVerifier.MAX_REQUEST_BODY_BYTES, maxBody.length);
            String maxSig = ReadQueryRequestSignatureVerifier.sign(
                SECRET, "POST", "/app/queries/search-orders", "search-orders", PLATFORM_ID, NOW_TS, maxBody);
            var maxResp = client.send(
                HttpRequest.newBuilder(uri("/app/queries/search-orders"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "search-orders")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, maxSig)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(maxBody))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(200, maxResp.statusCode());
            assertTrue(maxResp.body().contains("\"padLength\":" + padLen));
        }
    }

    @Test
    void rejectsInvalidRequestsWith401OversizedWith413AndNonQueryPathsWith404WithoutLeakage() throws Exception {
        Logger filterLogger = Logger.getLogger(AwsReadQueryRequestGuardFilter.class.getName());
        var capturedLogs = new ArrayList<String>();
        Handler logHandler = new Handler() {
            @Override public void publish(LogRecord record) {
                capturedLogs.add(record.getMessage() == null ? "" : record.getMessage());
            }
            @Override public void flush() {}
            @Override public void close() {}
        };
        filterLogger.addHandler(logHandler);
        try (HttpClient client = HttpClient.newHttpClient()) {
            byte[] body = "{\"customerId\":\"c1\",\"limit\":3}".getBytes(StandardCharsets.UTF_8);
            String validPostSig = ReadQueryRequestSignatureVerifier.sign(
                SECRET, "POST", "/app/queries/search-orders", "search-orders", PLATFORM_ID, NOW_TS, body);

            // Missing headers -> 401
            var missing = client.send(
                HttpRequest.newBuilder(uri("/app/queries/search-orders"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertUnauthorizedNoLeak(missing, validPostSig);

            // Bad signature -> 401
            var badSig = client.send(
                HttpRequest.newBuilder(uri("/app/queries/search-orders"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "search-orders")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, "v1=" + "f".repeat(64))
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertUnauthorizedNoLeak(badSig, validPostSig);

            // Tampered body -> 401
            var tampered = client.send(
                HttpRequest.newBuilder(uri("/app/queries/search-orders"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "search-orders")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, validPostSig)
                    .POST(HttpRequest.BodyPublishers.ofString("{\"customerId\":\"c2\",\"limit\":3}"))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertUnauthorizedNoLeak(tampered, validPostSig);

            // Mismatched queryId vs path -> 401
            String otherQuerySig = ReadQueryRequestSignatureVerifier.sign(
                SECRET, "POST", "/app/queries/list-items", "list-items", PLATFORM_ID, NOW_TS, body);
            var mismatched = client.send(
                HttpRequest.newBuilder(uri("/app/queries/search-orders"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "list-items")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, otherQuerySig)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertUnauthorizedNoLeak(mismatched, validPostSig);

            // Expired (-301s) and future (+301s) -> 401
            for (long offset : new long[] {-301L, 301L}) {
                String skewedTs = Long.toString(FIXED_NOW.getEpochSecond() + offset);
                String skewedSig = ReadQueryRequestSignatureVerifier.sign(
                    SECRET, "GET", "/app/queries/list-items", "list-items", PLATFORM_ID, skewedTs, new byte[0]);
                var skewed = client.send(
                    HttpRequest.newBuilder(uri("/app/queries/list-items"))
                        .timeout(TIMEOUT)
                        .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                        .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, skewedTs)
                        .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "list-items")
                        .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, skewedSig)
                        .GET()
                        .build(),
                    HttpResponse.BodyHandlers.ofString());
                assertUnauthorizedNoLeak(skewed, validPostSig);
            }

            // Duplicate signature header -> 401
            var dupSig = client.send(
                HttpRequest.newBuilder(uri("/app/queries/search-orders"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "search-orders")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, validPostSig)
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, "v1=" + "0".repeat(64))
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertUnauthorizedNoLeak(dupSig, validPostSig);

            // Reactive Uni endpoint rejects bad signature cleanly (offloaded abortWith + resume) -> 401
            var reactiveBad = client.send(
                HttpRequest.newBuilder(uri("/app/queries/reactive-search"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "reactive-search")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, "v1=" + "e".repeat(64))
                    .POST(HttpRequest.BodyPublishers.ofString("{\"customerId\":\"c_bad\",\"limit\":1}"))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertUnauthorizedNoLeak(reactiveBad, validPostSig);

            // Disallowed DELETE method -> 401
            var deleted = client.send(
                HttpRequest.newBuilder(uri("/app/queries/list-items"))
                    .timeout(TIMEOUT)
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "list-items")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, "v1=" + "b".repeat(64))
                    .DELETE()
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertUnauthorizedNoLeak(deleted, validPostSig);

            // Unmapped /app/queries/<unknown> with forged signature -> 401 (no route oracle)
            var unmapped = client.send(
                HttpRequest.newBuilder(uri("/app/queries/nonexistent-query"))
                    .timeout(TIMEOUT)
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "nonexistent-query")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, "v1=" + "a".repeat(64))
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertUnauthorizedNoLeak(unmapped, validPostSig);

            // Oversized > 16 KB (declared & chunked, blocking & reactive Uni) -> 413
            byte[] oversized = ("{\"pad\":\"" + "x".repeat(16_385) + "\"}").getBytes(StandardCharsets.UTF_8);
            String oversizedSig = ReadQueryRequestSignatureVerifier.sign(
                SECRET, "POST", "/app/queries/search-orders", "search-orders", PLATFORM_ID, NOW_TS, oversized);
            var tooLarge = client.send(
                HttpRequest.newBuilder(uri("/app/queries/search-orders"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "search-orders")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, oversizedSig)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(oversized))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(413, tooLarge.statusCode());
            assertEquals("no-store", tooLarge.headers().firstValue("Cache-Control").orElse(""));

            // Chunked oversized (no Content-Length) -> 413 via bounded stream read
            var chunkedTooLarge = client.send(
                HttpRequest.newBuilder(uri("/app/queries/search-orders"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "search-orders")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, oversizedSig)
                    .POST(HttpRequest.BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(oversized)))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(413, chunkedTooLarge.statusCode());
            assertEquals("no-store", chunkedTooLarge.headers().firstValue("Cache-Control").orElse(""));

            String reactiveOversizedSig = ReadQueryRequestSignatureVerifier.sign(
                SECRET, "POST", "/app/queries/reactive-search", "reactive-search", PLATFORM_ID, NOW_TS, oversized);
            var reactiveTooLarge = client.send(
                HttpRequest.newBuilder(uri("/app/queries/reactive-search"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID)
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "reactive-search")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, reactiveOversizedSig)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(oversized))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(413, reactiveTooLarge.statusCode());
            assertEquals("no-store", reactiveTooLarge.headers().firstValue("Cache-Control").orElse(""));

            // Non-/app/queries/* paths -> 404 with Cache-Control: no-store
            for (String path : List.of("/health", "/app/other-endpoint", "/app/queries", "/app/queries/")) {
                var notFound = client.send(
                    HttpRequest.newBuilder(uri(path)).timeout(TIMEOUT).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
                assertEquals(404, notFound.statusCode(), "Expected 404 for " + path);
                assertEquals("no-store", notFound.headers().firstValue("Cache-Control").orElse(""));
            }
            var execNotFound = client.send(
                HttpRequest.newBuilder(uri("/v1/executions"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{}"))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(404, execNotFound.statusCode());
            assertEquals("no-store", execNotFound.headers().firstValue("Cache-Control").orElse(""));

            for (String log : capturedLogs) {
                assertFalse(log.contains(SECRET), "Log leaked signing secret");
                assertFalse(log.contains(validPostSig), "Log leaked expected MAC");
            }
        } finally {
            filterLogger.removeHandler(logHandler);
        }
    }

    private static void assertUnauthorizedNoLeak(HttpResponse<String> response, String expectedMac) {
        assertEquals(401, response.statusCode());
        assertEquals("no-store", response.headers().firstValue("Cache-Control").orElse(""));
        assertFalse(response.body().contains(SECRET));
        assertFalse(response.body().contains(expectedMac));
    }

    private URI uri(String path) {
        return baseUri.resolve(path);
    }
}
