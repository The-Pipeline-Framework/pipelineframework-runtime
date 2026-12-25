package org.pipelineframework.aws.durable;

import static org.assertj.core.api.Assertions.assertThat;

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
import org.pipelineframework.orchestrator.RestTransitionWorkerProtocol;

/**
 * Mode A of dual-mode host HTTP verification: read-only host mode boots without worker signing or
 * write persistence, serves /app/queries/* routes, and returns 404 for transition worker endpoints.
 */
@Isolated
class ReadOnlyHostModeHttpTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @RegisterExtension
    static final QuarkusExtensionTest APPLICATION = DualModeHostHttpFixture.sharedApplication()
        .overrideConfigKey("pipeline.host.read-only", "true")
        .overrideConfigKey("tpf.aws.durable.pinned-rest-worker", "false")
        .overrideConfigKey("pipeline.orchestrator.worker.rest.server-enabled", "false")
        .overrideConfigKey("pipeline.orchestrator.mode", "QUEUE_ASYNC")
        .overrideConfigKey("persistence.schema.auto-create", "true")
        .overrideConfigKey("persistence.provider.class", "com.example.AbsentWriteProvider")
        .overrideConfigKey("persistence.sql.dialect", "absent-dialect");

    @TestHTTPResource("/")
    URI baseUri;

    @Inject
    PipelineHostConfig hostConfig;

    @Test
    void servesQueryRoutesAndDisablesWorkerRoutesInReadOnlyHostMode() throws Exception {
        assertThat(hostConfig.readOnly()).isTrue();

        try (HttpClient client = HttpClient.newHttpClient()) {
            var listResponse = client.send(
                HttpRequest.newBuilder(uri("/app/queries/list-items"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{}"))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertThat(listResponse.statusCode()).isEqualTo(200);
            assertThat(listResponse.body()).contains("\"list-items\"");

            var summaryResponse = client.send(
                HttpRequest.newBuilder(uri("/app/queries/item-summary"))
                    .timeout(TIMEOUT)
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertThat(summaryResponse.statusCode()).isEqualTo(200);
            assertThat(summaryResponse.body()).contains("\"item-summary\"");

            var executeResponse = client.send(
                HttpRequest.newBuilder(uri(RestTransitionWorkerProtocol.EXECUTE_PATH))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{}"))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertThat(executeResponse.statusCode()).isEqualTo(404);

            var capabilitiesResponse = client.send(
                HttpRequest.newBuilder(uri(RestTransitionWorkerProtocol.CAPABILITIES_PATH))
                    .timeout(TIMEOUT)
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertThat(capabilitiesResponse.statusCode()).isEqualTo(404);
        }
    }

    private URI uri(String path) {
        return baseUri.resolve(path);
    }
}
