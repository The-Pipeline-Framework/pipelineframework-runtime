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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerResponseContext;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MultivaluedHashMap;
import jakarta.ws.rs.core.MultivaluedMap;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;

import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AwsReadQueryRequestGuardFilterTest {
    private static final String SECRET = "guard-filter-unit-test-secret-0123456789abcdef";
    private static final Instant FIXED_NOW = Instant.parse("2026-12-25T20:00:00Z");
    private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);
    private static final String NOW_TS = Long.toString(FIXED_NOW.getEpochSecond());
    private static final String PLATFORM_ID = "platform-unit-1";

    @Test
    void activationMatrixRequiresBothReadOnlyAndGuardEnabled() {
        assertFalse(filterWith(Map.of()).isActive());
        assertFalse(filterWith(Map.of(
            AwsReadQueryRequestGuardFilter.READ_ONLY_PROPERTY, "false",
            AwsReadQueryRequestGuardFilter.GUARD_ENABLED_PROPERTY, "true")).isActive());
        assertFalse(filterWith(Map.of(
            AwsReadQueryRequestGuardFilter.READ_ONLY_PROPERTY, "true")).isActive());
        assertFalse(filterWith(Map.of(
            AwsReadQueryRequestGuardFilter.READ_ONLY_PROPERTY, "true",
            AwsReadQueryRequestGuardFilter.GUARD_ENABLED_PROPERTY, "false")).isActive());
        assertTrue(filterWith(Map.of(
            AwsReadQueryRequestGuardFilter.READ_ONLY_PROPERTY, "true",
            AwsReadQueryRequestGuardFilter.GUARD_ENABLED_PROPERTY, "true")).isActive());
        // Unrecognized non-blank token fails closed (active)
        assertTrue(filterWith(Map.of(
            AwsReadQueryRequestGuardFilter.READ_ONLY_PROPERTY, "true",
            AwsReadQueryRequestGuardFilter.GUARD_ENABLED_PROPERTY, "yes")).isActive());

        // Inactive filter is a clean no-op even for unsigned non-query requests
        var inactive = filterWith(Map.of(AwsReadQueryRequestGuardFilter.READ_ONLY_PROPERTY, "true"));
        var ctx = mockRequest("POST", "/health", new MultivaluedHashMap<>(), new byte[0]);
        inactive.filter(ctx);
        verify(ctx, never()).abortWith(any());
    }

    @Test
    void allowsValidSignedRequestAndReplaysExactBodyBytesUpTo16Kb() throws IOException {
        var filter = activeFilter(SECRET);
        byte[] exactMax = ("{\"pad\":\"" + "a".repeat(ReadQueryRequestSignatureVerifier.MAX_REQUEST_BODY_BYTES - 10) + "\"}")
            .getBytes(StandardCharsets.UTF_8);
        assertEquals(ReadQueryRequestSignatureVerifier.MAX_REQUEST_BODY_BYTES, exactMax.length);

        var headers = signedHeaders(SECRET, "POST", "/app/queries/search-items", "search-items", NOW_TS, exactMax);
        headers.putSingle(HttpHeaders.CONTENT_LENGTH, Integer.toString(exactMax.length));
        var ctx = mockRequest("POST", "/app/queries/search-items", headers, exactMax);

        filter.filter(ctx);

        verify(ctx, never()).abortWith(any());
        var streamCaptor = ArgumentCaptor.forClass(InputStream.class);
        verify(ctx).setEntityStream(streamCaptor.capture());
        assertArrayEquals(exactMax, streamCaptor.getValue().readAllBytes());
    }

    @Test
    void rejectsNonQueryPathsWith404AndOversizedBodiesWith413() {
        var filter = activeFilter(SECRET);

        for (String path : List.of("/health", "/app/queries", "/app/queries/", "/app/other", "/app/queries/../secret")) {
            var ctx = mockRequest("GET", path, new MultivaluedHashMap<>(), new byte[0]);
            filter.filter(ctx);
            Response aborted = captureAbort(ctx);
            assertEquals(404, aborted.getStatus());
            assertEquals("no-store", aborted.getHeaderString(HttpHeaders.CACHE_CONTROL));
            assertEquals("nosniff", aborted.getHeaderString("X-Content-Type-Options"));
        }

        // Declared Content-Length > 16 KB fails before reading stream
        var declaredHeaders = new MultivaluedHashMap<String, String>();
        declaredHeaders.putSingle(HttpHeaders.CONTENT_LENGTH,
            Integer.toString(ReadQueryRequestSignatureVerifier.MAX_REQUEST_BODY_BYTES + 1));
        var declaredCtx = mockRequest("POST", "/app/queries/search-items", declaredHeaders, new byte[0]);
        filter.filter(declaredCtx);
        Response declaredAbort = captureAbort(declaredCtx);
        assertEquals(413, declaredAbort.getStatus());
        assertEquals("no-store", declaredAbort.getHeaderString(HttpHeaders.CACHE_CONTROL));

        // Undeclared / chunked stream > 16 KB fails during bounded read
        byte[] oversized = new byte[ReadQueryRequestSignatureVerifier.MAX_REQUEST_BODY_BYTES + 1];
        var streamHeaders = signedHeaders(SECRET, "POST", "/app/queries/search-items", "search-items", NOW_TS, oversized);
        var streamCtx = mockRequest("POST", "/app/queries/search-items", streamHeaders, oversized);
        filter.filter(streamCtx);
        Response streamAbort = captureAbort(streamCtx);
        assertEquals(413, streamAbort.getStatus());
        assertEquals("no-store", streamAbort.getHeaderString(HttpHeaders.CACHE_CONTROL));
    }

    @Test
    void failsClosed401WithoutLeakingSecretOrMacOnMissingKeyInvalidKeyDuplicateHeadersOrReadError() {
        Logger logger = Logger.getLogger(AwsReadQueryRequestGuardFilter.class.getName());
        var logs = new ArrayList<String>();
        Handler handler = new Handler() {
            @Override public void publish(LogRecord record) {
                logs.add(record.getMessage() == null ? "" : record.getMessage());
            }
            @Override public void flush() {}
            @Override public void close() {}
        };
        logger.addHandler(handler);
        try {
            byte[] body = "{\"id\":\"1\"}".getBytes(StandardCharsets.UTF_8);
            var validHeaders = signedHeaders(SECRET, "POST", "/app/queries/search-items", "search-items", NOW_TS, body);
            String sig = validHeaders.getFirst(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER);

            // Missing signing key when guard forced on
            var missingKeyFilter = filterWith(Map.of(
                AwsReadQueryRequestGuardFilter.READ_ONLY_PROPERTY, "true",
                AwsReadQueryRequestGuardFilter.GUARD_ENABLED_PROPERTY, "true"));
            var missingCtx = mockRequest("POST", "/app/queries/search-items", validHeaders, body);
            missingKeyFilter.filter(missingCtx);
            Response missingResp = captureAbort(missingCtx);
            assertEquals(401, missingResp.getStatus());
            assertEquals("no-store", missingResp.getHeaderString(HttpHeaders.CACHE_CONTROL));
            assertFalse(String.valueOf(missingResp.getEntity()).contains(SECRET));
            assertFalse(String.valueOf(missingResp.getEntity()).contains(sig));

            // Invalid signing key (< 32 bytes)
            var invalidKeyFilter = activeFilter("short-key");
            var invalidKeyCtx = mockRequest("POST", "/app/queries/search-items", validHeaders, body);
            invalidKeyFilter.filter(invalidKeyCtx);
            assertEquals(401, captureAbort(invalidKeyCtx).getStatus());

            // Duplicate signature header
            var dupHeaders = new MultivaluedHashMap<String, String>(validHeaders);
            dupHeaders.add(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, "v1=" + "0".repeat(64));
            var dupCtx = mockRequest("POST", "/app/queries/search-items", dupHeaders, body);
            activeFilter(SECRET).filter(dupCtx);
            assertEquals(401, captureAbort(dupCtx).getStatus());

            // Stream IOException -> 401
            var failingStream = new InputStream() {
                @Override public int read() throws IOException {
                    throw new IOException("simulated read failure");
                }
            };
            var ioCtx = mockRequestWithStream("POST", "/app/queries/search-items", validHeaders, failingStream);
            activeFilter(SECRET).filter(ioCtx);
            assertEquals(401, captureAbort(ioCtx).getStatus());

            // Custom tighter clock skew (10s): -11s rejected, -10s accepted
            var tightFilter = filterWith(Map.of(
                AwsReadQueryRequestGuardFilter.READ_ONLY_PROPERTY, "true",
                AwsReadQueryRequestGuardFilter.GUARD_ENABLED_PROPERTY, "true",
                AwsReadQueryRequestGuardFilter.SIGNING_KEY_PROPERTY, SECRET,
                AwsReadQueryRequestGuardFilter.MAX_CLOCK_SKEW_SECONDS_PROPERTY, "10"));
            String ts11 = Long.toString(FIXED_NOW.getEpochSecond() - 11);
            var h11 = signedHeaders(SECRET, "POST", "/app/queries/search-items", "search-items", ts11, body);
            var ctx11 = mockRequest("POST", "/app/queries/search-items", h11, body);
            tightFilter.filter(ctx11);
            assertEquals(401, captureAbort(ctx11).getStatus());

            String ts10 = Long.toString(FIXED_NOW.getEpochSecond() - 10);
            var h10 = signedHeaders(SECRET, "POST", "/app/queries/search-items", "search-items", ts10, body);
            var ctx10 = mockRequest("POST", "/app/queries/search-items", h10, body);
            tightFilter.filter(ctx10);
            verify(ctx10, never()).abortWith(any());

            for (String log : logs) {
                assertFalse(log.contains(SECRET));
                assertFalse(log.contains("short-key"));
                assertFalse(log.contains(sig));
            }
        } finally {
            logger.removeHandler(handler);
        }
    }

    @Test
    void snapStartDeferredSsmResolutionCachesPostRestoreAndClearsOnCheckpoint() {
        String arn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/query-signing/r4/env_prod/v1";
        String version = "3";
        var ssmCalls = new java.util.concurrent.atomic.AtomicInteger();
        var props = Map.of(
            AwsReadQueryRequestGuardFilter.READ_ONLY_PROPERTY, "true",
            AwsReadQueryRequestGuardFilter.GUARD_ENABLED_PROPERTY, "true",
            org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.QUERY_SIGNING_PARAMETER_ARN_PROPERTY, arn,
            org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.QUERY_SIGNING_PARAMETER_VERSION_PROPERTY, version);
        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(props, "test", 300))
            .build();
        AwsReadQueryRequestGuardFilter.clearCachedSecrets();
        var filter = new AwsReadQueryRequestGuardFilter(config, FIXED_CLOCK, request -> {
            ssmCalls.incrementAndGet();
            return software.amazon.awssdk.services.ssm.model.GetParameterResponse.builder()
                .parameter(software.amazon.awssdk.services.ssm.model.Parameter.builder()
                    .arn(arn)
                    .name("/tpf/query-signing/r4/env_prod/v1")
                    .version(3L)
                    .type(software.amazon.awssdk.services.ssm.model.ParameterType.SECURE_STRING)
                    .value(SECRET)
                    .build())
                .build();
        });

        try {
            // Before first request: zero SSM reads and zero cached secret bytes.
            assertEquals(0, ssmCalls.get());
            assertFalse(AwsReadQueryRequestGuardFilter.hasCachedSecretForTest());

            byte[] body = "{\"q\":\"ok\"}".getBytes(StandardCharsets.UTF_8);
            String ts = Long.toString(FIXED_NOW.getEpochSecond());
            var headers = signedHeaders(SECRET, "POST", "/app/queries/search-items", "search-items", ts, body);

            // First post-restore verified call resolves SSM once and caches it.
            var ctx1 = mockRequest("POST", "/app/queries/search-items", headers, body);
            filter.filter(ctx1);
            verify(ctx1, never()).abortWith(any());
            assertEquals(1, ssmCalls.get());
            assertTrue(AwsReadQueryRequestGuardFilter.hasCachedSecretForTest());

            // Second warm call reuses cached secret without calling SSM again.
            var ctx2 = mockRequest("POST", "/app/queries/search-items", headers, body);
            filter.filter(ctx2);
            verify(ctx2, never()).abortWith(any());
            assertEquals(1, ssmCalls.get());

            // Checkpoint / restore clears cached bytes and forces a fresh lazy SSM load.
            AwsReadQueryRequestGuardFilter.clearCachedSecrets();
            assertFalse(AwsReadQueryRequestGuardFilter.hasCachedSecretForTest());
            assertFalse(AwsReadQueryRequestGuardFilter.hasLazySsmClientForTest());

            var ctx3 = mockRequest("POST", "/app/queries/search-items", headers, body);
            filter.filter(ctx3);
            verify(ctx3, never()).abortWith(any());
            assertEquals(2, ssmCalls.get());

            // Failing SSM loader fails closed 401 with Cache-Control: no-store.
            AwsReadQueryRequestGuardFilter.clearCachedSecrets();
            var failingFilter = new AwsReadQueryRequestGuardFilter(config, FIXED_CLOCK, request -> {
                throw new IllegalStateException("ssm unavailable");
            });
            var ctx4 = mockRequest("POST", "/app/queries/search-items", headers, body);
            failingFilter.filter(ctx4);
            Response aborted = captureAbort(ctx4);
            assertEquals(401, aborted.getStatus());
            assertEquals("no-store", aborted.getHeaderString(HttpHeaders.CACHE_CONTROL));
        } finally {
            AwsReadQueryRequestGuardFilter.clearCachedSecrets();
        }
    }

    @Test
    void defaultLazySsmClientConfiguresBoundedApiTimeouts() {
        String previousRegion = System.getProperty("aws.region");
        try {
            System.setProperty("aws.region", "us-east-2");
            try (var client = AwsReadQueryRequestGuardFilter.buildDefaultSsmClient()) {
                var override = client.serviceClientConfiguration().overrideConfiguration();
                assertEquals(java.util.Optional.of(java.time.Duration.ofSeconds(15)), override.apiCallTimeout());
                assertEquals(java.util.Optional.of(java.time.Duration.ofSeconds(5)), override.apiCallAttemptTimeout());
            }
        } finally {
            if (previousRegion == null) {
                System.clearProperty("aws.region");
            } else {
                System.setProperty("aws.region", previousRegion);
            }
        }
    }

    @Test
    void logsSplitTimingWithoutSecretsOnColdSsmAndResetsAcrossCheckpoint() {
        String arn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/query-signing/test";
        String version = "4";
        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(Map.of(
                AwsReadQueryRequestGuardFilter.READ_ONLY_PROPERTY, "true",
                AwsReadQueryRequestGuardFilter.GUARD_ENABLED_PROPERTY, "true",
                "tpf.aws.query-signing.parameter-arn", arn,
                "tpf.aws.query-signing.parameter-version", version), "test", 300))
            .build();
        var filter = new AwsReadQueryRequestGuardFilter(config, FIXED_CLOCK, request ->
            software.amazon.awssdk.services.ssm.model.GetParameterResponse.builder()
                .parameter(software.amazon.awssdk.services.ssm.model.Parameter.builder()
                    .name("/tpf/query-signing/test")
                    .arn(arn)
                    .type(software.amazon.awssdk.services.ssm.model.ParameterType.SECURE_STRING)
                    .version(Long.parseLong(version))
                    .value(SECRET)
                    .build())
                .build());

        Logger logger = Logger.getLogger(AwsReadQueryRequestGuardFilter.class.getName());
        Level previousLevel = logger.getLevel();
        boolean previousUseParent = logger.getUseParentHandlers();
        List<LogRecord> records = new ArrayList<>();
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                records.add(record);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        logger.addHandler(capture);
        logger.setLevel(Level.FINE);
        logger.setUseParentHandlers(false);
        try {
            AwsReadQueryRequestGuardFilter.clearCachedSecrets();
            byte[] body = "{\"q\":\"x\"}".getBytes(StandardCharsets.UTF_8);
            var headers = signedHeaders(SECRET, "POST", "/app/queries/search-items", "search-items", NOW_TS, body);
            var response = mock(ContainerResponseContext.class);
            when(response.getStatus()).thenReturn(200);

            // Cold request after reset emits INFO timing breakdown with zero secret leakage.
            var ctx1 = mockRequest("POST", "/app/queries/search-items", headers, body);
            filter.filter(ctx1);
            filter.filter(ctx1, response);
            assertEquals(1, records.size());
            LogRecord coldRecord = records.getFirst();
            assertEquals(Level.INFO, coldRecord.getLevel());
            String coldMessage = java.text.MessageFormat.format(coldRecord.getMessage(), coldRecord.getParameters());
            assertTrue(coldMessage.contains("firstAfterReset=true"));
            assertTrue(coldMessage.contains("coldSsm=true"));
            assertTrue(coldMessage.contains("ssmClientInitMs="));
            assertTrue(coldMessage.contains("ssmGetParameterMs="));
            assertTrue(coldMessage.contains("guardMs="));
            assertTrue(coldMessage.contains("handlerMs="));
            assertTrue(coldMessage.contains("totalMs="));
            assertTrue(coldMessage.contains("status=200"));
            assertFalse(coldMessage.contains(SECRET));
            assertFalse(coldMessage.contains(arn));
            assertFalse(coldMessage.contains(headers.getFirst(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER)));

            // Verify numeric fields are pre-formatted as ungrouped strings (no locale commas at >= 1,000 ms).
            for (int i = 2; i <= 7; i++) {
                assertTrue(coldRecord.getParameters()[i] instanceof String,
                    "Timing parameter index " + i + " must be a String to avoid MessageFormat grouping commas");
                assertFalse(((String) coldRecord.getParameters()[i]).contains(","));
            }

            // Warm request logs only at FINE.
            var ctx2 = mockRequest("POST", "/app/queries/search-items", headers, body);
            filter.filter(ctx2);
            filter.filter(ctx2, response);
            assertEquals(2, records.size());
            LogRecord warmRecord = records.get(1);
            assertEquals(Level.FINE, warmRecord.getLevel());
            String warmMessage = java.text.MessageFormat.format(warmRecord.getMessage(), warmRecord.getParameters());
            assertTrue(warmMessage.contains("firstAfterReset=false"));
            assertTrue(warmMessage.contains("coldSsm=false"));

            // After checkpoint/restore clear, next request emits INFO again.
            AwsReadQueryRequestGuardFilter.clearCachedSecrets();
            var ctx3 = mockRequest("POST", "/app/queries/search-items", headers, body);
            filter.filter(ctx3);
            filter.filter(ctx3, response);
            assertEquals(3, records.size());
            LogRecord postRestore = records.get(2);
            assertEquals(Level.INFO, postRestore.getLevel());
            String restoreMessage = java.text.MessageFormat.format(postRestore.getMessage(), postRestore.getParameters());
            assertTrue(restoreMessage.contains("firstAfterReset=true"));
            assertTrue(restoreMessage.contains("coldSsm=true"));
        } finally {
            logger.removeHandler(capture);
            logger.setLevel(previousLevel);
            logger.setUseParentHandlers(previousUseParent);
            AwsReadQueryRequestGuardFilter.clearCachedSecrets();
        }
    }

    private static AwsReadQueryRequestGuardFilter activeFilter(String secret) {
        return filterWith(Map.of(
            AwsReadQueryRequestGuardFilter.READ_ONLY_PROPERTY, "true",
            AwsReadQueryRequestGuardFilter.GUARD_ENABLED_PROPERTY, "true",
            AwsReadQueryRequestGuardFilter.SIGNING_KEY_PROPERTY, secret));
    }

    private static AwsReadQueryRequestGuardFilter filterWith(Map<String, String> props) {
        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(props, "test", 300))
            .build();
        return new AwsReadQueryRequestGuardFilter(config, FIXED_CLOCK);
    }

    private static MultivaluedMap<String, String> signedHeaders(
        String secret, String method, String path, String queryId, String timestamp, byte[] body) {
        var headers = new MultivaluedHashMap<String, String>();
        headers.putSingle(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, PLATFORM_ID);
        headers.putSingle(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, timestamp);
        headers.putSingle(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, queryId);
        headers.putSingle(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER,
            ReadQueryRequestSignatureVerifier.sign(secret, method, path, queryId, PLATFORM_ID, timestamp, body));
        return headers;
    }

    private static ContainerRequestContext mockRequest(
        String method, String rawPath, MultivaluedMap<String, String> headers, byte[] body) {
        return mockRequestWithStream(method, rawPath, headers, new ByteArrayInputStream(body));
    }

    private static ContainerRequestContext mockRequestWithStream(
        String method, String rawPath, MultivaluedMap<String, String> headers, InputStream stream) {
        var ctx = mock(ContainerRequestContext.class);
        var uriInfo = mock(UriInfo.class);
        Map<String, Object> properties = new HashMap<>();
        when(ctx.getMethod()).thenReturn(method);
        when(ctx.getUriInfo()).thenReturn(uriInfo);
        when(uriInfo.getRequestUri()).thenReturn(URI.create("https://localhost" + rawPath));
        when(ctx.getHeaders()).thenReturn(headers);
        when(ctx.getEntityStream()).thenReturn(stream);
        when(ctx.getProperty(any())).thenAnswer(inv -> properties.get(inv.getArgument(0)));
        org.mockito.Mockito.doAnswer(inv -> {
            properties.put(inv.getArgument(0), inv.getArgument(1));
            return null;
        }).when(ctx).setProperty(any(), any());
        return ctx;
    }

    private static Response captureAbort(ContainerRequestContext ctx) {
        var captor = ArgumentCaptor.forClass(Response.class);
        verify(ctx).abortWith(captor.capture());
        return captor.getValue();
    }
}
