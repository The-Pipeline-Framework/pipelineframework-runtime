package org.pipelineframework.aws.durable;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import com.sun.net.httpserver.HttpServer;
import io.quarkus.test.QuarkusExtensionTest;
import io.smallrye.config.ConfigSourceFactory;
import org.jboss.shrinkwrap.api.asset.StringAsset;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.orchestrator.PipelineBundleCapabilities;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.persistence.sql.SnapshotSqlAdapter;
import org.pipelineframework.persistence.sql.SqlColumnSpec;
import org.pipelineframework.persistence.sql.SqlColumnType;
import org.pipelineframework.persistence.sql.SqlParameterSink;
import org.pipelineframework.persistence.sql.SqlTableSpec;

/**
 * Shared Quarkus HTTP application fixture booted in both read-only host mode and pinned-worker mode.
 */
final class DualModeHostHttpFixture {
    static final String WORKER_PARAMETER_ARN =
        "arn:aws:ssm:us-east-1:123456789012:parameter/tpf/worker-signing/dual-mode-fixture/worker";
    static final String WORKER_PARAMETER_NAME = "/tpf/worker-signing/dual-mode-fixture/worker";
    static final long WORKER_PARAMETER_VERSION = 7L;
    static final String WORKER_SIGNING_SECRET = "dual-mode-pinned-worker-signing-key-32-bytes";
    static final String ARTIFACT_ID = "dual-mode-fixture";
    static final String ARTIFACT_DIGEST = "sha256:" + "a".repeat(64);

    private static final PipelineContractDescriptor CONTRACT = new PipelineContractDescriptor(
        1,
        "org.pipelineframework.aws.durable.dualmode",
        "dual-mode-contract-v1",
        "b".repeat(64),
        "FUNCTION",
        "REST",
        ARTIFACT_ID,
        false,
        "monolith",
        List.of(),
        PipelineBundleCapabilities.defaults());

    private DualModeHostHttpFixture() {
    }

    static QuarkusExtensionTest sharedApplication() {
        return new QuarkusExtensionTest()
            .withApplicationRoot(archive -> archive
                .addClasses(
                    DualModeHostHttpFixture.class,
                    AwsDurableDeploymentConfigSourceFactory.class,
                    AwsDurableRestEndpointFilter.class,
                    ReadQueryFixtureResource.class,
                    FixtureSnapshot.class,
                    FixtureSnapshotAdapter.class)
                .addAsServiceProvider(ConfigSourceFactory.class, AwsDurableDeploymentConfigSourceFactory.class)
                .addAsResource(new StringAsset(json(CONTRACT)), PipelineContractDescriptor.RESOURCE_PATH)
                .addAsResource(new StringAsset(json(Map.of("order", List.of()))), "META-INF/pipeline/order.json"))
            .overrideConfigKey("quarkus.devservices.enabled", "false")
            .overrideConfigKey("quarkus.http.test-port", "0");
    }

    private static String json(Object value) {
        try {
            return PipelineJson.mapper().writeValueAsString(value);
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    @ApplicationScoped
    @Path("/app/queries")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public static class ReadQueryFixtureResource {
        @POST
        @Path("list-items")
        public Response listItems(String body) {
            return Response.ok(Map.of("query", "list-items", "items", List.of("item-1", "item-2"))).build();
        }

        @GET
        @Path("item-summary")
        public Response itemSummary() {
            return Response.ok(Map.of("query", "item-summary", "count", 2)).build();
        }
    }

    record FixtureSnapshot(String id, String label) {
    }

    @ApplicationScoped
    public static class FixtureSnapshotAdapter implements SnapshotSqlAdapter<FixtureSnapshot> {
        private static final SqlTableSpec SPEC = new SqlTableSpec(
            "dual_mode_fixture_snapshot",
            List.of(
                SqlColumnSpec.primaryKey("id", SqlColumnType.VARCHAR),
                SqlColumnSpec.column("label", SqlColumnType.VARCHAR, false)));

        @Override
        public Class<FixtureSnapshot> type() {
            return FixtureSnapshot.class;
        }

        @Override
        public SqlTableSpec tableSpec() {
            return SPEC;
        }

        @Override
        public void bind(FixtureSnapshot value, SqlParameterSink sink) {
            sink.addNullable(value.id(), SqlColumnType.VARCHAR);
            sink.addNullable(value.label(), SqlColumnType.VARCHAR);
        }
    }

    static final class LoopbackSsmStub implements AutoCloseable {
        private final HttpServer server;
        private final String endpointUrl;

        private LoopbackSsmStub(HttpServer server) {
            this.server = server;
            this.endpointUrl = "http://127.0.0.1:" + server.getAddress().getPort();
        }

        static LoopbackSsmStub start() {
            try {
                HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
                String payload = "{\"Parameter\":{"
                    + "\"ARN\":\"" + WORKER_PARAMETER_ARN + "\","
                    + "\"Name\":\"" + WORKER_PARAMETER_NAME + "\","
                    + "\"Type\":\"SecureString\","
                    + "\"Value\":\"" + WORKER_SIGNING_SECRET + "\","
                    + "\"Version\":" + WORKER_PARAMETER_VERSION
                    + "}}";
                byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
                server.createContext("/", exchange -> {
                    exchange.getRequestBody().readAllBytes();
                    exchange.getResponseHeaders().add("Content-Type", "application/x-amz-json-1.1");
                    exchange.sendResponseHeaders(200, bytes.length);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(bytes);
                    }
                });
                server.start();
                return new LoopbackSsmStub(server);
            } catch (IOException failure) {
                throw new IllegalStateException("Failed to start loopback SSM stub", failure);
            }
        }

        String endpointUrl() {
            return endpointUrl;
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
