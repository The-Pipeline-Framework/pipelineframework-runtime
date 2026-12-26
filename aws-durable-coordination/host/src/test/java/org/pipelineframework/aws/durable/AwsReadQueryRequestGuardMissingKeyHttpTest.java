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

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import jakarta.inject.Inject;

import io.quarkus.test.QuarkusExtensionTest;
import io.quarkus.test.common.http.TestHTTPResource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Isolated;
import org.pipelineframework.runtime.aws.query.AwsReadQueryRequestGuardFilter;
import org.pipelineframework.runtime.aws.query.ReadQueryRequestSignatureVerifier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies fail-closed behavior when {@code pipeline.host.read-query.guard-enabled=true} is
 * explicitly set on a read-only host without a signing key.
 */
@Isolated
class AwsReadQueryRequestGuardMissingKeyHttpTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Instant FIXED_NOW = Instant.parse("2026-12-25T20:00:00Z");
    private static final String NOW_TS = Long.toString(FIXED_NOW.getEpochSecond());

    @RegisterExtension
    static final QuarkusExtensionTest APPLICATION = ReadQueryGuardHttpFixture.baseApplication()
        .overrideConfigKey("pipeline.host.read-only", "true")
        .overrideConfigKey("pipeline.host.read-query.guard-enabled", "true");

    @TestHTTPResource("/")
    URI baseUri;

    @Inject
    AwsReadQueryRequestGuardFilter filter;

    @BeforeEach
    void setUp() {
        filter.useClock(Clock.fixed(FIXED_NOW, ZoneOffset.UTC));
    }

    @AfterEach
    void tearDown() {
        filter.resetClock();
    }

    @Test
    void failsClosedWhenGuardForcedEnabledWithoutSigningKey() throws Exception {
        assertTrue(filter.isActive());

        try (HttpClient client = HttpClient.newHttpClient()) {
            byte[] body = "{\"customerId\":\"c1\",\"limit\":1}".getBytes(StandardCharsets.UTF_8);
            String sig = ReadQueryRequestSignatureVerifier.sign(
                ReadQueryGuardHttpFixture.QUERY_SIGNING_SECRET,
                "POST",
                "/app/queries/search-orders",
                "search-orders",
                "platform-1",
                NOW_TS,
                body);

            var queryResp = client.send(
                HttpRequest.newBuilder(baseUri.resolve("/app/queries/search-orders"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header(ReadQueryRequestSignatureVerifier.PLATFORM_ID_HEADER, "platform-1")
                    .header(ReadQueryRequestSignatureVerifier.TIMESTAMP_HEADER, NOW_TS)
                    .header(ReadQueryRequestSignatureVerifier.QUERY_ID_HEADER, "search-orders")
                    .header(ReadQueryRequestSignatureVerifier.SIGNATURE_HEADER, sig)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(401, queryResp.statusCode());
            assertEquals("no-store", queryResp.headers().firstValue("Cache-Control").orElse(""));

            var healthResp = client.send(
                HttpRequest.newBuilder(baseUri.resolve("/health")).timeout(TIMEOUT).GET().build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(404, healthResp.statusCode());
            assertEquals("no-store", healthResp.headers().firstValue("Cache-Control").orElse(""));
        }
    }
}
