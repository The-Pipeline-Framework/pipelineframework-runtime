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
import java.time.Duration;
import jakarta.inject.Inject;

import io.quarkus.test.QuarkusExtensionTest;
import io.quarkus.test.common.http.TestHTTPResource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Isolated;
import org.pipelineframework.config.PipelineHostConfig;
import org.pipelineframework.runtime.aws.query.AwsReadQueryRequestGuardFilter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies local-dev clean no-op when {@code pipeline.host.read-only=true} has neither SSM query
 * signing parameters nor explicit {@code pipeline.host.read-query.guard-enabled=true}.
 */
@Isolated
class AwsReadQueryRequestGuardLocalDevHttpTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @RegisterExtension
    static final QuarkusExtensionTest APPLICATION = ReadQueryGuardHttpFixture.baseApplication()
        .overrideConfigKey("pipeline.host.read-only", "true");

    @TestHTTPResource("/")
    URI baseUri;

    @Inject
    AwsReadQueryRequestGuardFilter filter;

    @Inject
    PipelineHostConfig hostConfig;

    @Test
    void actsAsNoOpInUnconfiguredLocalReadOnlyMode() throws Exception {
        assertTrue(hostConfig.readOnly());
        assertFalse(hostConfig.readQuery().guardEnabled());
        assertFalse(filter.isActive());

        try (HttpClient client = HttpClient.newHttpClient()) {
            var getResp = client.send(
                HttpRequest.newBuilder(baseUri.resolve("/app/queries/list-items?limit=2")).timeout(TIMEOUT).GET().build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(200, getResp.statusCode());

            var postResp = client.send(
                HttpRequest.newBuilder(baseUri.resolve("/app/queries/reactive-search"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"customerId\":\"local\",\"limit\":1}"))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(200, postResp.statusCode());
            assertTrue(postResp.body().contains("\"customerId\":\"local\""));

            var healthResp = client.send(
                HttpRequest.newBuilder(baseUri.resolve("/health")).timeout(TIMEOUT).GET().build(),
                HttpResponse.BodyHandlers.ofString());
            assertEquals(200, healthResp.statusCode());
        }
    }
}
