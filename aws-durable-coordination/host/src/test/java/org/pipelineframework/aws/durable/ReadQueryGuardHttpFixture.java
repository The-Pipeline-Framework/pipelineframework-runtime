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

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import com.sun.net.httpserver.HttpServer;
import io.quarkus.test.QuarkusExtensionTest;
import io.smallrye.mutiny.Uni;
import org.pipelineframework.runtime.aws.query.AwsReadQueryRequestGuardFilter;

/**
 * Shared Quarkus REST HTTP fixture for verifying {@link AwsReadQueryRequestGuardFilter} end-to-end
 * across active SSM-pinned, forced-guard missing-key, local-dev, and non-read-only modes.
 */
final class ReadQueryGuardHttpFixture {
    static final String QUERY_SIGNING_ARN =
        "arn:aws:ssm:us-east-1:123456789012:parameter/tpf/query-signing/http-fixture/v1";
    static final String QUERY_SIGNING_NAME = "/tpf/query-signing/http-fixture/v1";
    static final long QUERY_SIGNING_VERSION = 5L;
    static final String QUERY_SIGNING_SECRET = "http-fixture-query-signing-secret-0123456789ab";

    private ReadQueryGuardHttpFixture() {
    }

    static QuarkusExtensionTest baseApplication() {
        // AwsReadQueryRequestGuardFilter and AwsDurablePinnedWorkerConfigSourceFactory are
        // auto-discovered from pipelineframework-runtime-aws (Jandex + ServiceLoader).
        return new QuarkusExtensionTest()
            .withApplicationRoot(archive -> archive
                .addClasses(
                    ReadQueryGuardHttpFixture.class,
                    TestQueriesResource.class,
                    TestOtherResource.class,
                    SearchRequest.class))
            .overrideConfigKey("quarkus.devservices.enabled", "false")
            .overrideConfigKey("quarkus.http.test-port", "0");
    }

    public static class SearchRequest {
        public String customerId;
        public int limit;
        public String pad;
    }

    @ApplicationScoped
    @Path("/app/queries")
    @Produces(MediaType.APPLICATION_JSON)
    public static class TestQueriesResource {
        @GET
        @Path("list-items")
        public Response listItems(@QueryParam("limit") Integer limit, @QueryParam("status") String status) {
            var body = new LinkedHashMap<String, Object>();
            body.put("queryId", "list-items");
            body.put("limit", limit == null ? 0 : limit);
            body.put("status", status == null ? "" : status);
            return Response.ok(body).build();
        }

        @POST
        @Path("search-orders")
        @Consumes(MediaType.APPLICATION_JSON)
        public Response searchOrders(SearchRequest request) {
            var body = new LinkedHashMap<String, Object>();
            body.put("queryId", "search-orders");
            body.put("customerId", request == null || request.customerId == null ? "" : request.customerId);
            body.put("limit", request == null ? 0 : request.limit);
            body.put("padLength", request == null || request.pad == null ? 0 : request.pad.length());
            return Response.ok(body).build();
        }

        @POST
        @Path("reactive-search")
        @Consumes(MediaType.APPLICATION_JSON)
        public Uni<Map<String, Object>> reactiveSearch(SearchRequest request) {
            var body = new LinkedHashMap<String, Object>();
            body.put("queryId", "reactive-search");
            body.put("customerId", request == null || request.customerId == null ? "" : request.customerId);
            body.put("limit", request == null ? 0 : request.limit);
            return Uni.createFrom().item(body);
        }
    }

    @ApplicationScoped
    @Path("/")
    @Produces(MediaType.APPLICATION_JSON)
    public static class TestOtherResource {
        @GET
        @Path("health")
        public Response health() {
            return Response.ok(Map.of("status", "UP")).build();
        }

        @GET
        @Path("app/other-endpoint")
        public Response otherEndpoint() {
            return Response.ok(Map.of("ok", true)).build();
        }

        @POST
        @Path("v1/executions")
        @Consumes(MediaType.APPLICATION_JSON)
        public Response executions(String body) {
            return Response.ok(Map.of("accepted", true)).build();
        }
    }

    static final class LoopbackSsmStub implements AutoCloseable {
        private final HttpServer server;
        private final String endpointUrl;
        private final AtomicInteger calls = new AtomicInteger();

        private LoopbackSsmStub(HttpServer server) {
            this.server = server;
            this.endpointUrl = "http://127.0.0.1:" + server.getAddress().getPort();
        }

        static LoopbackSsmStub start() {
            try {
                HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
                var stub = new LoopbackSsmStub(server);
                String payload = "{\"Parameter\":{"
                    + "\"ARN\":\"" + QUERY_SIGNING_ARN + "\","
                    + "\"Name\":\"" + QUERY_SIGNING_NAME + "\","
                    + "\"Type\":\"SecureString\","
                    + "\"Value\":\"" + QUERY_SIGNING_SECRET + "\","
                    + "\"Version\":" + QUERY_SIGNING_VERSION
                    + "}}";
                byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
                server.createContext("/", exchange -> {
                    stub.calls.incrementAndGet();
                    exchange.getRequestBody().readAllBytes();
                    exchange.getResponseHeaders().add("Content-Type", "application/x-amz-json-1.1");
                    exchange.sendResponseHeaders(200, bytes.length);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(bytes);
                    }
                });
                server.start();
                return stub;
            } catch (IOException failure) {
                throw new IllegalStateException("Failed to start loopback SSM stub", failure);
            }
        }

        String endpointUrl() {
            return endpointUrl;
        }

        int callCount() {
            return calls.get();
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
