package org.pipelineframework.aws.durable;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import jakarta.inject.Inject;

import io.quarkus.test.QuarkusExtensionTest;
import io.quarkus.test.common.http.TestHTTPResource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Isolated;
import org.pipelineframework.config.PipelineHostConfig;
import org.pipelineframework.orchestrator.RestTransitionWorkerProtocol;
import org.pipelineframework.orchestrator.TransitionWorkerSignature;

/**
 * Mode B of dual-mode host HTTP verification: pinned-worker mode boots with signed worker
 * capabilities, rejects unsigned worker probes with 401, and hard-404s /app/queries/* routes.
 */
@Isolated
class PinnedWorkerHostModeHttpTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final String ORIGINAL_SSM_ENDPOINT = System.getProperty("aws.endpointUrlSsm");
    private static final String ORIGINAL_REGION = System.getProperty("aws.region");
    private static final String ORIGINAL_ACCESS_KEY = System.getProperty("aws.accessKeyId");
    private static final String ORIGINAL_SECRET_KEY = System.getProperty("aws.secretAccessKey");
    private static final DualModeHostHttpFixture.LoopbackSsmStub SSM_STUB = startSsmStub();

    @RegisterExtension
    static final QuarkusExtensionTest APPLICATION = DualModeHostHttpFixture.sharedApplication()
        .overrideConfigKey("pipeline.host.read-only", "false")
        .overrideConfigKey("tpf.aws.durable.pinned-rest-worker", "true")
        .overrideConfigKey("tpf.aws.durable.rest-signing-region", "us-east-1")
        .overrideConfigKey("tpf.aws.durable.worker-parameter-arn", DualModeHostHttpFixture.WORKER_PARAMETER_ARN)
        .overrideConfigKey("tpf.aws.durable.worker-parameter-version",
            Long.toString(DualModeHostHttpFixture.WORKER_PARAMETER_VERSION))
        .overrideConfigKey("pipeline.orchestrator.mode", "SYNC")
        .overrideConfigKey("pipeline.orchestrator.process-loops-disabled", "true")
        .overrideConfigKey("pipeline.orchestrator.state-provider", "memory")
        .overrideConfigKey("pipeline.orchestrator.releases.registry.provider", "memory")
        .overrideConfigKey("pipeline.orchestrator.releases.storage.provider", "local")
        .overrideConfigKey("pipeline.orchestrator.worker.rest.server-enabled", "true")
        .overrideConfigKey("pipeline.orchestrator.worker.rest.shared-secret-ref",
            "config:tpf.aws.durable.worker-signing-key")
        .overrideConfigKey("pipeline.orchestrator.worker.artifact-id", DualModeHostHttpFixture.ARTIFACT_ID)
        .overrideConfigKey("pipeline.orchestrator.worker.artifact-digest", DualModeHostHttpFixture.ARTIFACT_DIGEST)
        .overrideConfigKey("persistence.schema.auto-create", "false");

    @TestHTTPResource("/")
    URI baseUri;

    @Inject
    PipelineHostConfig hostConfig;

    private static DualModeHostHttpFixture.LoopbackSsmStub startSsmStub() {
        DualModeHostHttpFixture.LoopbackSsmStub stub = DualModeHostHttpFixture.LoopbackSsmStub.start();
        System.setProperty("aws.endpointUrlSsm", stub.endpointUrl());
        System.setProperty("aws.region", "us-east-1");
        System.setProperty("aws.accessKeyId", "test-access-key");
        System.setProperty("aws.secretAccessKey", "test-secret-key");
        return stub;
    }

    @AfterAll
    static void tearDownSsmStub() {
        SSM_STUB.close();
        restoreProperty("aws.endpointUrlSsm", ORIGINAL_SSM_ENDPOINT);
        restoreProperty("aws.region", ORIGINAL_REGION);
        restoreProperty("aws.accessKeyId", ORIGINAL_ACCESS_KEY);
        restoreProperty("aws.secretAccessKey", ORIGINAL_SECRET_KEY);
    }

    private static void restoreProperty(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }

    @Test
    void enforcesWorkerSigningAndHardBlocksQueryRoutesInPinnedWorkerMode() throws Exception {
        assertThat(hostConfig.readOnly()).isFalse();

        try (HttpClient client = HttpClient.newHttpClient()) {
            String timestamp = Instant.now().toString();
            String nonce = UUID.randomUUID().toString();
            String signature = TransitionWorkerSignature.sign(
                DualModeHostHttpFixture.WORKER_SIGNING_SECRET,
                RestTransitionWorkerProtocol.CAPABILITIES_METHOD,
                RestTransitionWorkerProtocol.CAPABILITIES_PATH,
                timestamp,
                nonce,
                new byte[0]);

            var signedCapabilities = client.send(
                HttpRequest.newBuilder(uri(RestTransitionWorkerProtocol.CAPABILITIES_PATH))
                    .timeout(TIMEOUT)
                    .header(TransitionWorkerSignature.TIMESTAMP_HEADER, timestamp)
                    .header(TransitionWorkerSignature.NONCE_HEADER, nonce)
                    .header(TransitionWorkerSignature.SIGNATURE_HEADER, signature)
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertThat(signedCapabilities.statusCode()).isEqualTo(200);
            assertThat(signedCapabilities.body()).contains(DualModeHostHttpFixture.ARTIFACT_ID);

            var unsignedCapabilities = client.send(
                HttpRequest.newBuilder(uri(RestTransitionWorkerProtocol.CAPABILITIES_PATH))
                    .timeout(TIMEOUT)
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertThat(unsignedCapabilities.statusCode()).isEqualTo(401);

            var listResponse = client.send(
                HttpRequest.newBuilder(uri("/app/queries/list-items"))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{}"))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertThat(listResponse.statusCode()).isEqualTo(404);

            var summaryResponse = client.send(
                HttpRequest.newBuilder(uri("/app/queries/item-summary"))
                    .timeout(TIMEOUT)
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString());
            assertThat(summaryResponse.statusCode()).isEqualTo(404);
        }
    }

    private URI uri(String path) {
        return baseUri.resolve(path);
    }
}
