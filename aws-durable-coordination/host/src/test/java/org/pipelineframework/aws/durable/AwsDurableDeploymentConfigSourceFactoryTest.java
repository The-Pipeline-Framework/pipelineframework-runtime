package org.pipelineframework.aws.durable;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

import io.smallrye.config.ConfigSourceFactory;
import io.smallrye.config.EnvConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.smallrye.config.PropertiesConfigSource;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueResponse;
import software.amazon.awssdk.services.ssm.model.GetParameterRequest;
import software.amazon.awssdk.services.ssm.model.GetParameterResponse;
import software.amazon.awssdk.services.ssm.model.Parameter;
import software.amazon.awssdk.services.ssm.model.ParameterType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AwsDurableDeploymentConfigSourceFactoryTest {
    private static final String VERSION = "01234567890123456789012345678901";
    private static final String SECRET = "a-pinned-signing-key-with-at-least-32-characters";

    @Test
    void inProcessHasNoRemoteWorkerAndRejectsConflictingConfigurationBeforeSecretReads() {
        var values = validConfiguration();
        String request = "pipeline.orchestrator.worker.sqs.request-queue-url";
        String response = "pipeline.orchestrator.worker.sqs.response-queue-url";
        values.remove(request);
        values.remove(response);
        values.put("tpf.aws.durable.transition-worker-placement", "IN_PROCESS");
        var requests = new ArrayList<GetSecretValueRequest>();
        var config = build(values, requests).getConfigMapping(PipelineOrchestratorConfig.class);
        assertThat(config.workerSqs().isEnabled()).isFalse();
        assertThat(config.workerRest().isEnabled()).isFalse();
        assertThat(config.workerGrpc().isEnabled()).isFalse();
        requests.clear();
        for (String target : List.of(request, response, "pipeline.orchestrator.worker.rest.base-url",
            "pipeline.orchestrator.worker.grpc.endpoint")) {
            var override = new PropertiesConfigSource(Map.of(target, "https://unexpected.example/queue"), "override", 900);
            assertThatThrownBy(() -> build(values, requests, override)).hasMessageContaining("In-process placement");
            assertThat(requests).isEmpty();
        }
        values.remove("tpf.aws.durable.transition-worker-placement");
        assertThatThrownBy(() -> build(values, requests)).hasMessageContaining(request);
        assertThat(requests).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "command-effect-table, pipeline.command.effect-store",
        "query-capture-table, pipeline.query.capture-store"})
    void pinsOptionalDurableStoreBeforeResolvingSigningKeys(String binding, String prefix) {
        var values = validConfiguration();
        values.put("tpf.aws.durable." + binding, "test-durable-store");
        var requests = new ArrayList<GetSecretValueRequest>();
        var config = build(values, requests);
        assertThat(config.getValue(prefix + ".provider", String.class)).isEqualTo("dynamo");
        assertThat(config.getValue(prefix + ".dynamo.table", String.class)).isEqualTo("test-durable-store");
        for (String property : List.of(prefix + ".provider", prefix + ".dynamo.table")) {
            requests.clear();
            var override = new PropertiesConfigSource(Map.of(property, "different"), "override", 900);
            assertThatThrownBy(() -> build(values, requests, override)).isInstanceOf(IllegalArgumentException.class);
            assertThat(requests).isEmpty();
        }
        values.put("tpf.aws.durable." + binding, "bad/table");
        requests.clear();
        assertThatThrownBy(() -> build(values, requests)).isInstanceOf(IllegalArgumentException.class);
        assertThat(requests).isEmpty();
    }

    @Test
    void discoversTheFactoryWithoutLoadingAwsOrSecretsInOrdinaryBuilds() {
        assertThat(ServiceLoader.load(ConfigSourceFactory.class).stream()
            .map(ServiceLoader.Provider::type)).contains(AwsDurableDeploymentConfigSourceFactory.class);
        var requests = new ArrayList<GetSecretValueRequest>();
        build(Map.of(), requests);
        assertThat(requests).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
        "tpf.aws.durable.command-effect-table", "tpf.aws.durable.query-capture-table", "tpf.aws.durable.resume-token-secret-arn", "tpf.aws.durable.worker-secret-arn",
        "tpf.aws.durable.resume-token-secret-version", "tpf.aws.durable.worker-secret-version",
        "pipeline.orchestrator.resume-token-secret", "pipeline.orchestrator.worker.sqs.shared-secret",
        "pipeline.orchestrator.worker.sqs.shared-secret-ref", "tpf.aws.durable.configuration"})
    void partialSecretConfigurationRequiresPreflightBeforeAnyRead(String property) {
        var requests = new ArrayList<GetSecretValueRequest>();
        var values = Map.of(property, property.endsWith("configuration") ? "{}" : SECRET);
        assertThatThrownBy(() -> build(values, requests)).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("requires preflight validation").hasMessageNotContaining(SECRET);
        assertThat(requests).isEmpty();
    }

    @Test
    void transitionWorkerStartsWithOnlyAWorkerSigningReference() {
        var secrets = new ArrayList<GetSecretValueRequest>();
        var parameters = new ArrayList<GetParameterRequest>();
        var config = buildSsm(transitionWorkerConfiguration(), secrets, parameters, this::validParameterResponse);
        var runtime = config.getConfigMapping(PipelineOrchestratorConfig.class);
        assertThat(runtime.mode().name()).isEqualTo("SYNC");
        assertThat(runtime.processLoopsDisabled()).isTrue();
        assertThat(runtime.workerSqs().requestQueueUrl()).isEmpty();
        assertThat(runtime.workerSqs().responseQueueUrl()).contains("https://sqs.eu-west-1.amazonaws.com/123456789012/replies");
        assertThat(runtime.workerSqs().sharedSecretRef()).contains("env:TRANSITION_SIGNING_KEY");
        assertThat(secrets).isEmpty();
        assertThat(parameters).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "quarkus.lambda.handler, aws-durable-action",
        "pipeline.orchestrator.mode, QUEUE_ASYNC",
        "pipeline.orchestrator.process-loops-disabled, false",
        "tpf.aws.durable.configuration, {}",
        "tpf.aws.durable.deployment-validation, validated",
        "tpf.aws.durable.entry-id, retained-transition",
        "tpf.aws.durable.shared-rest-coordination, true",
        "tpf.aws.durable.pinned-rest-worker, true",
        "tpf.aws.durable.worker-secret-arn, unexpected-secret",
        "pipeline.orchestrator.resume-token-secret, unexpected-secret",
        "pipeline.orchestrator.worker.sqs.shared-secret, unexpected-secret",
        "pipeline.orchestrator.worker.sqs.request-queue-url, https://unexpected.example/queue",
        "pipeline.orchestrator.queue-url, https://unexpected.example/work"})
    void rejectsMixedTransitionWorkerConfigurationBeforeAnySecretRead(String key, String value) {
        var config = transitionWorkerConfiguration();
        config.put(key, value);
        assertNoProviderRead(config);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
        "pipeline.orchestrator.pipeline-id", "pipeline.orchestrator.release-version",
        "pipeline.orchestrator.sqs.region", "pipeline.orchestrator.worker.sqs.response-queue-url",
        "pipeline.orchestrator.worker.sqs.shared-secret-ref"})
    void requiresExplicitTransitionWorkerSettings(String key) {
        var config = transitionWorkerConfiguration();
        config.remove(key);
        assertNoProviderRead(config);
    }

    private Map<String, String> transitionWorkerConfiguration() {
        return new HashMap<>(Map.of(
            "tpf.aws.durable.transition-worker-only", "true",
            "quarkus.lambda.handler", "aws-durable-transition-worker",
            "pipeline.orchestrator.mode", "SYNC",
            "pipeline.orchestrator.process-loops-disabled", "true",
            "pipeline.orchestrator.pipeline-id", "test-pipeline",
            "pipeline.orchestrator.release-version", "test-release",
            "pipeline.orchestrator.sqs.region", "eu-west-1",
            "pipeline.orchestrator.worker.sqs.response-queue-url", "https://sqs.eu-west-1.amazonaws.com/123456789012/replies",
            "pipeline.orchestrator.worker.sqs.shared-secret-ref", "env:TRANSITION_SIGNING_KEY"));
    }

    @Test
    void httpAdmissionRequiresValidatedDeploymentAndUnqualifiedTrustedFamily() {
        String family = "arn:aws:lambda:eu-west-1:123456789012:function:coordinator";
        var values = validConfiguration();
        values.put("tpf.aws.durable.http.enabled", "true");
        var requests = new ArrayList<GetSecretValueRequest>();
        assertThatThrownBy(() -> build(values, requests)).hasMessageContaining("http.coordinator-function-family");
        values.put("tpf.aws.durable.http.coordinator-function-family", family + ":active");
        assertThatThrownBy(() -> build(values, requests)).hasMessageContaining("trusted coordinator family");
        values.put("tpf.aws.durable.http.coordinator-function-family", family);
        values.put("quarkus.lambda.handler", "aws-durable-work-item");
        assertThatThrownBy(() -> build(values, requests)).hasMessageContaining("HTTP handler");
        values.remove("quarkus.lambda.handler");
        assertThat(requests).isEmpty();
        assertThat(build(values, requests).getValue("tpf.aws.durable.http.enabled", Boolean.class)).isTrue();
        assertThat(requests).hasSize(2);
        values.remove("tpf.aws.durable.deployment-validation");
        requests.clear();
        assertThatThrownBy(() -> build(values, requests)).hasMessageContaining("requires preflight validation");
        assertThat(requests).isEmpty();
    }

    @Test
    void resolvesBothExactVersionsOnceIntoExistingRuntimeConfiguration() {
        var requests = new ArrayList<GetSecretValueRequest>();
        SmallRyeConfig config = build(validConfiguration(), requests);
        assertThat(config.getValue("pipeline.orchestrator.resume-token-secret", String.class)).isEqualTo(SECRET);
        assertThat(config.getValue("pipeline.orchestrator.worker.sqs.shared-secret", String.class)).isEqualTo(SECRET);
        assertThat(requests).hasSize(2).allSatisfy(request -> {
            assertThat(request.versionId()).isEqualTo(VERSION);
            assertThat(request.versionStage()).isNull();
            assertThat(request.secretId()).startsWith("arn:aws:secretsmanager:");
        });
        config.getValue("pipeline.orchestrator.resume-token-secret", String.class);
        assertThat(requests).hasSize(2);
        var runtime = config.getConfigMapping(PipelineOrchestratorConfig.class);
        assertThat(runtime.stateProvider()).isEqualTo("dynamo");
        assertThat(runtime.releases().registry().provider()).isEqualTo("dynamo");
        assertThat(runtime.releases().storage().provider()).isEqualTo("s3");
        assertThat(runtime.workerSqs().sharedSecret()).contains(SECRET);
        var source = java.util.stream.StreamSupport.stream(config.getConfigSources().spliterator(), false)
            .filter(candidate -> candidate.getName().equals("aws-durable-pinned-signing-keys")).findFirst().orElseThrow();
        assertThat(source.toString()).doesNotContain(SECRET);
        assertThatThrownBy(() -> source.getProperties().put("anything", "value"))
            .isInstanceOf(UnsupportedOperationException.class);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"true", ""})
    void rejectsLocalDispatchOrMissingQueueIsolationBeforeReadingSigningKeys(String value) {
        var values = validConfiguration();
        if (value.isEmpty()) values.remove("pipeline.orchestrator.sqs.local-loopback");
        else values.put("pipeline.orchestrator.sqs.local-loopback", value);
        var requests = new ArrayList<GetSecretValueRequest>();
        assertThatThrownBy(() -> build(values, requests)).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("sqs.local-loopback");
        assertThat(requests).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {500, 900})
    void compactSettingsCannotHideAnEffectiveLocalDispatchOverride(int ordinal) throws Exception {
        var values = validConfiguration();
        var compact = new HashMap<String, String>();
        values.entrySet().removeIf(entry -> {
            if (!entry.getKey().startsWith("pipeline.orchestrator.")) return false;
            compact.put(entry.getKey().substring("pipeline.orchestrator.".length()), entry.getValue());
            return true;
        });
        values.put("tpf.aws.durable.configuration", new tools.jackson.databind.ObjectMapper().writeValueAsString(compact));
        var requests = new ArrayList<GetSecretValueRequest>();
        var override = new PropertiesConfigSource(Map.of("pipeline.orchestrator.sqs.local-loopback", "true"),
            "unsafe-override", ordinal);
        assertThatThrownBy(() -> build(values, requests, override)).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("sqs.local-loopback");
        assertThat(requests).isEmpty();
    }

    @SuppressWarnings("unchecked")
    @Test
    void nativeConfigurationEnqueuesOnceWithoutInvokingLocalExecutionObservers() throws Exception {
        var config = build(validConfiguration(), new ArrayList<>());
        var runtime = config.getConfigMapping(PipelineOrchestratorConfig.class);
        var client = org.mockito.Mockito.mock(software.amazon.awssdk.services.sqs.SqsClient.class);
        var event = org.mockito.Mockito.mock(jakarta.enterprise.event.Event.class);
        var work = new org.pipelineframework.orchestrator.ExecutionWorkItem("tenant-a", "execution-a");
        org.mockito.Mockito.when(event.fireAsync(org.mockito.ArgumentMatchers.any()))
            .thenReturn(java.util.concurrent.CompletableFuture.completedFuture(work));
        var constructor = org.pipelineframework.orchestrator.SqsWorkDispatcher.class.getDeclaredConstructor(
            software.amazon.awssdk.services.sqs.SqsClient.class, PipelineOrchestratorConfig.class,
            jakarta.enterprise.event.Event.class);
        constructor.setAccessible(true);
        var dispatcher = constructor.newInstance(client, runtime, event);
        dispatcher.enqueueNow(work).await().atMost(java.time.Duration.ofSeconds(5));
        org.mockito.Mockito.verify(client).sendMessage(org.mockito.ArgumentMatchers.any(
            software.amazon.awssdk.services.sqs.model.SendMessageRequest.class));
        org.mockito.Mockito.verifyNoInteractions(event);
    }

    @Test
    void selectsPinnedSsmVersionsWithoutReadingSecretsManager() {
        var secretRequests = new ArrayList<GetSecretValueRequest>();
        var parameterRequests = new ArrayList<GetParameterRequest>();
        var config = buildSsm(validSsmConfiguration(), secretRequests, parameterRequests,
            this::validParameterResponse);
        assertThat(config.getValue("pipeline.orchestrator.resume-token-secret", String.class)).isEqualTo(SECRET);
        assertThat(config.getValue("pipeline.orchestrator.worker.sqs.shared-secret", String.class)).isEqualTo(SECRET);
        assertThat(secretRequests).isEmpty();
        assertThat(parameterRequests).hasSize(2).allSatisfy(request -> {
            assertThat(request.name()).startsWith("arn:aws:ssm:eu-west-1:123456789012:parameter/tpf/pilot/").endsWith(":7");
            assertThat(request.withDecryption()).isTrue();
        });
        config.getValue("pipeline.orchestrator.resume-token-secret", String.class);
        assertThat(parameterRequests).hasSize(2);
    }

    @Test
    void ssmSelectionRejectsInvalidAndMixedReferencesBeforeEitherProviderRead() {
        var valid = validSsmConfiguration();
        for (String missing : List.of("tpf.aws.durable.resume-token-parameter-arn",
            "tpf.aws.durable.resume-token-parameter-version", "tpf.aws.durable.worker-parameter-arn",
            "tpf.aws.durable.worker-parameter-version")) {
            var values = new HashMap<>(valid); values.remove(missing);
            assertNoProviderRead(values);
        }
        for (Map.Entry<String, String> invalid : List.of(
            Map.entry("tpf.aws.durable.signing-source", "UNKNOWN"),
            Map.entry("tpf.aws.durable.resume-token-parameter-arn", "name-only"),
            Map.entry("tpf.aws.durable.resume-token-parameter-version", "latest"),
            Map.entry("tpf.aws.durable.resume-token-parameter-version", "0"),
            Map.entry("tpf.aws.durable.resume-token-parameter-version", "-1"),
            Map.entry("tpf.aws.durable.resume-token-parameter-version", "9223372036854775808"),
            Map.entry("tpf.aws.durable.resume-token-secret-arn", "arn:aws:secretsmanager:eu-west-1:123456789012:secret:other-abcdef"),
            Map.entry("pipeline.orchestrator.worker.sqs.shared-secret-ref", "env:worker"),
            Map.entry("pipeline.orchestrator.resume-token-secret", SECRET))) {
            var values = new HashMap<>(valid); values.put(invalid.getKey(), invalid.getValue());
            assertNoProviderRead(values);
        }
        var same = new HashMap<>(valid);
        same.put("tpf.aws.durable.worker-parameter-arn", same.get("tpf.aws.durable.resume-token-parameter-arn"));
        assertNoProviderRead(same);
        var smWithSsmField = validConfiguration();
        smWithSsmField.put("tpf.aws.durable.worker-parameter-version", "7");
        assertNoProviderRead(smWithSsmField);
        var noPreflight = new HashMap<>(valid); noPreflight.remove("tpf.aws.durable.deployment-validation");
        assertNoProviderRead(noPreflight);
    }

    @Test
    void ssmFlatParameterNameMatchesExactArnResource() {
        var values = validSsmConfiguration();
        values.put("tpf.aws.durable.resume-token-parameter-arn",
            "arn:aws:ssm:eu-west-1:123456789012:parameter/resume-token");
        values.put("tpf.aws.durable.worker-parameter-arn",
            "arn:aws:ssm:eu-west-1:123456789012:parameter/worker");
        var config = buildSsm(values, new ArrayList<>(), new ArrayList<>(), request -> {
            String arn = request.name().substring(0, request.name().lastIndexOf(':'));
            return GetParameterResponse.builder().parameter(Parameter.builder().arn(arn)
                .name(arn.substring(arn.indexOf(":parameter/") + ":parameter/".length()))
                .version(7L).type(ParameterType.SECURE_STRING).value(SECRET).build()).build();
        });
        assertThat(config.getValue("pipeline.orchestrator.resume-token-secret", String.class)).isEqualTo(SECRET);
        assertThat(config.getValue("pipeline.orchestrator.worker.sqs.shared-secret", String.class)).isEqualTo(SECRET);
    }

    @Test
    void ssmResponseIdentityTypeVersionAndLengthFailuresRevealNoKey() {
        var valid = validSsmConfiguration();
        var request = GetParameterRequest.builder()
            .name(valid.get("tpf.aws.durable.resume-token-parameter-arn") + ":7").withDecryption(true).build();
        var good = validParameterResponse(request).parameter();
        var oversized = "é".repeat(2050); // 2-byte UTF-8 characters: 4,100 bytes.
        for (Parameter bad : List.of(
            good.toBuilder().arn("arn:aws:ssm:eu-west-1:123456789012:parameter/other").build(),
            good.toBuilder().name("/other").build(),
            good.toBuilder().version(8L).build(),
            good.toBuilder().type(ParameterType.STRING).build(),
            good.toBuilder().value("short").build(),
            good.toBuilder().value(" ".repeat(32)).build(),
            good.toBuilder().value(oversized).build(),
            good.toBuilder().value((String) null).build())) {
            var parameterRequests = new ArrayList<GetParameterRequest>();
            assertThatThrownBy(() -> buildSsm(valid, new ArrayList<>(), parameterRequests,
                ignored -> GetParameterResponse.builder().parameter(bad).build()))
                .isInstanceOf(IllegalStateException.class).hasMessageNotContaining(SECRET);
            assertThat(parameterRequests).hasSize(1); // First invalid read prevents the second read and any config source.
        }
        assertThatThrownBy(() -> buildSsm(valid, new ArrayList<>(), new ArrayList<>(),
            ignored -> GetParameterResponse.builder().build())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> buildSsm(valid, new ArrayList<>(), new ArrayList<>(),
            ignored -> null)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void ssmSecondReadFailureDoesNotPublishPartialKeysOrProviderError() {
        var parameterRequests = new ArrayList<GetParameterRequest>();
        assertThatThrownBy(() -> buildSsm(validSsmConfiguration(), new ArrayList<>(), parameterRequests,
            request -> {
                if (request.name().contains("worker")) throw new IllegalStateException(SECRET);
                return validParameterResponse(request);
            })).isInstanceOf(IllegalStateException.class).hasMessageNotContaining(SECRET).hasNoCause();
        assertThat(parameterRequests).hasSize(2);
    }

    @Test
    void ssmSecondResponseIdentityMismatchFailsAfterBothExactReads() {
        var parameterRequests = new ArrayList<GetParameterRequest>();
        assertThatThrownBy(() -> buildSsm(validSsmConfiguration(), new ArrayList<>(), parameterRequests,
            request -> {
                var response = validParameterResponse(request);
                if (request.name().contains("worker")) {
                    return response.toBuilder().parameter(response.parameter().toBuilder().version(8L).build()).build();
                }
                return response;
            })).isInstanceOf(IllegalStateException.class).hasMessageNotContaining(SECRET);
        assertThat(parameterRequests).hasSize(2);
    }

    @Test
    void missingTablesWrongProvidersPlaintextAndFloatingVersionsFailBeforeAnyRead() {
        for (String property : List.of("pipeline.orchestrator.dynamo.execution-payload-table",
            "pipeline.orchestrator.worker.sqs.response-queue-url", "pipeline.orchestrator.worker.sqs.contract-version",
            "pipeline.orchestrator.worker.sqs.artifact-id", "pipeline.orchestrator.worker.sqs.artifact-digest",
            "tpf.aws.durable.worker-secret-version")) {
            var values = validConfiguration(); values.remove(property);
            var requests = new ArrayList<GetSecretValueRequest>();
            assertThatThrownBy(() -> build(values, requests)).isInstanceOf(IllegalArgumentException.class);
            assertThat(requests).isEmpty();
        }
        for (Map.Entry<String, String> invalid : Map.of(
            "pipeline.orchestrator.state-provider", "memory",
            "pipeline.orchestrator.idempotency-policy", "SERVER_KEY_ONLY",
            "pipeline.orchestrator.resume-token-secret", SECRET,
            "pipeline.orchestrator.worker.sqs.shared-secret-ref", "env:secret",
            "tpf.aws.durable.worker-secret-version", "AWSCURRENT",
            "tpf.aws.durable.estimated-operations", "3001",
            "tpf.aws.durable.sqs-visibility-seconds", "900",
            "tpf.aws.durable.retention-days", "91").entrySet()) {
            var values = validConfiguration(); values.put(invalid.getKey(), invalid.getValue());
            var requests = new ArrayList<GetSecretValueRequest>();
            assertThatThrownBy(() -> build(values, requests)).isInstanceOf(IllegalArgumentException.class);
            assertThat(requests).isEmpty();
        }
    }

    @Test
    void providerDenialAndWrongResponseVersionFailClosedWithoutExposingSecret() {
        var values = validConfiguration();
        assertThatThrownBy(() -> new SmallRyeConfigBuilder().withSources(new PropertiesConfigSource(values, "deployment", 300))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(request -> {
                throw new IllegalStateException(SECRET);
            })).build()).isInstanceOf(IllegalStateException.class).hasMessageNotContaining(SECRET).hasNoCause();
        assertThatThrownBy(() -> new SmallRyeConfigBuilder().withSources(new PropertiesConfigSource(values, "deployment", 300))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(request -> GetSecretValueResponse.builder()
                .arn(request.secretId()).versionId("wrong-version").secretString(SECRET).build())).build())
            .isInstanceOf(IllegalStateException.class).hasMessageNotContaining(SECRET);
    }

    @Test
    void compactDeploymentSettingsPreserveRuntimeMappingWithoutDuplicatingLongEnvironmentNames() throws Exception {
        var values = validConfiguration();
        var compact = new HashMap<String, String>();
        values.entrySet().removeIf(entry -> {
            if (!entry.getKey().startsWith("pipeline.orchestrator.")) return false;
            compact.put(entry.getKey().substring("pipeline.orchestrator.".length()), entry.getValue());
            return true;
        });
        values.put("tpf.aws.durable.configuration", new tools.jackson.databind.ObjectMapper().writeValueAsString(compact));
        var requests = new ArrayList<GetSecretValueRequest>();
        var config = build(values, requests);
        assertThat(config.getConfigMapping(PipelineOrchestratorConfig.class).dynamo().executionTable()).isEqualTo("test_execution");
        assertThat(config.getConfigMapping(PipelineOrchestratorConfig.class).sqs().localLoopback()).isFalse();
        assertThat(config.getConfigMapping(PipelineOrchestratorConfig.class).idempotencyPolicy().name()).isEqualTo("CLIENT_KEY_REQUIRED");
        assertThat(config.getConfigMapping(PipelineOrchestratorConfig.class).workerSqs().contractVersion())
            .contains("sha256:" + "a".repeat(64));
        assertThat(config.getConfigMapping(PipelineOrchestratorConfig.class).workerSqs().artifactId()).contains("test-artifact");
        assertThat(config.getValue("pipeline.orchestrator.resume-token-secret", String.class)).isEqualTo(SECRET);
        assertThat(requests).hasSize(2);
        values.remove("tpf.aws.durable.deployment-validation");
        assertThatThrownBy(() -> build(values, new ArrayList<>())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void malformedDuplicateOrPlaintextCompactSettingsFailBeforeReadsWithoutEchoingValues() {
        for (String encoded : List.of("[]", "{\"mode\":\"QUEUE_ASYNC\",\"mode\":\"SYNC\"}",
            "{\"resume-token-secret\":\"" + SECRET + "\"}", "{\"mode\":12}")) {
            var values = validConfiguration(); values.put("tpf.aws.durable.configuration", encoded);
            var requests = new ArrayList<GetSecretValueRequest>();
            assertThatThrownBy(() -> build(values, requests)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageNotContaining(SECRET).hasNoCause();
            assertThat(requests).isEmpty();
        }
    }

    @Test
    void sharedWorkerSecretReferenceAllowsAtSignsInTheSecretName() {
        String arn = "arn:aws:secretsmanager:us-east-1:123456789012:secret:worker@app-aB1234";
        String version = "12345678-1234-1234-1234-123456789012";
        var request = AwsDurableDeploymentConfigSourceFactory.restWorkerSecretRequest(
            "tpf.aws.durable.rest-credential." + arn + "@" + version);
        assertThat(request.secretId()).isEqualTo(arn);
        assertThat(request.versionId()).isEqualTo(version);
    }

    @Test
    void sharedCoordinatorStartsWithoutApplicationCoordinatesOrWorkerSigningKey() {
        var values = validConfiguration();
        values.keySet().removeIf(key -> key.startsWith("pipeline.orchestrator.worker.sqs.")
            || key.equals("pipeline.orchestrator.pipeline-id") || key.equals("pipeline.orchestrator.release-version")
            || key.startsWith("tpf.aws.durable.worker-secret-"));
        values.put("tpf.aws.durable.shared-rest-coordination", "true");
        values.put("tpf.aws.durable.rest-signing-region", "us-east-1");
        values.put("pipeline.orchestrator.control-plane.enabled", "true");
        values.put("pipeline.orchestrator.control-plane.require-remote-worker", "true");
        values.put("pipeline.orchestrator.control-plane.payload-materialization", "SERIALIZED");
        values.put("pipeline.orchestrator.worker.targeting-mode", "registered-rest");

        var requests = new ArrayList<GetSecretValueRequest>();
        var config = build(values, requests);
        assertThat(requests).hasSize(1);
        assertThat(requests.getFirst().secretId()).isEqualTo(values.get("tpf.aws.durable.resume-token-secret-arn"));
        assertThat(config.getOptionalValue("pipeline.orchestrator.worker.sqs.shared-secret", String.class)).isEmpty();

        values.put("tpf.aws.durable.refreshable-rest-targets", "true");
        values.put("tpf.aws.durable.rest-target-key", "tpf/rest-targets/regional.properties");
        values.put("tpf.aws.durable.rest-worker-parameter-arn-prefix", "arn:aws:ssm:us-east-1:123456789012:parameter/tpf/worker-signing/");
        values.put("tpf.aws.durable.resume-token-parameter-arn", "arn:aws:ssm:us-east-1:123456789012:parameter/tpf/resume-token");
        values.put("tpf.aws.durable.resume-token-parameter-version", "7");
        assertNoProviderRead(values);
        values.remove("tpf.aws.durable.resume-token-secret-arn");
        values.remove("tpf.aws.durable.resume-token-secret-version");
        var parameters = new ArrayList<GetParameterRequest>();
        var refreshable = buildSsm(values, new ArrayList<>(), parameters, this::validParameterResponse);
        assertThat(parameters).containsExactly(GetParameterRequest.builder()
            .name(values.get("tpf.aws.durable.resume-token-parameter-arn") + ":7").withDecryption(true).build());
        assertThat(refreshable.getValue("pipeline.orchestrator.resume-token-secret", String.class)).isEqualTo(SECRET);
    }

    @Test
    void independentWorkerResolvesOnlyItsPinnedCredentialWithoutSemanticTables() {
        var values = validConfiguration();
        values.keySet().removeIf(key -> key.startsWith("pipeline.orchestrator.dynamo.")
            || key.startsWith("pipeline.orchestrator.releases.")
            || key.contains("resume-token") || key.equals("tpf.aws.durable.binding-table")
            || key.equals("pipeline.orchestrator.state-provider"));
        values.put("tpf.aws.durable.pinned-rest-worker", "true");
        values.put("tpf.aws.durable.rest-signing-region", "us-east-1");
        values.put("pipeline.orchestrator.worker.rest.server-enabled", "true");
        values.put("pipeline.orchestrator.worker.artifact-id", "artifact");
        values.put("pipeline.orchestrator.worker.artifact-digest", "digest");
        values.put("pipeline.orchestrator.state-provider", "memory");
        values.put("pipeline.orchestrator.releases.registry.provider", "memory");
        values.put("pipeline.orchestrator.releases.storage.provider", "local");
        values.put("pipeline.orchestrator.mode", "SYNC");
        values.put("tpf.aws.durable.signing-source", "SECRETS_MANAGER");
        var requests = new ArrayList<GetSecretValueRequest>();
        var config = build(values, requests);
        assertThat(requests).hasSize(1);
        assertThat(requests.getFirst().secretId()).isEqualTo(values.get("tpf.aws.durable.worker-secret-arn"));
        assertThat(config.getOptionalValue("pipeline.orchestrator.resume-token-secret", String.class)).isEmpty();
        assertThat(config.getValue("tpf.aws.durable.worker-signing-key", String.class)).isEqualTo(SECRET);
        requests.clear();
        values.put("tpf.aws.durable.resume-token-secret-arn", "forbidden");
        assertThatThrownBy(() -> build(values, requests)).isInstanceOf(IllegalArgumentException.class);
        assertThat(requests).isEmpty();
        values.remove("tpf.aws.durable.resume-token-secret-arn");
        values.put("pipeline.orchestrator.state-provider", "dynamo");
        assertThatThrownBy(() -> build(values, requests)).isInstanceOf(IllegalArgumentException.class);
        assertThat(requests).isEmpty();

        values.put("pipeline.orchestrator.state-provider", "memory");
        values.put("tpf.aws.durable.worker-parameter-arn", "arn:aws:ssm:us-east-1:123456789012:parameter/tpf/worker-signing/example/worker");
        values.put("tpf.aws.durable.worker-parameter-version", "7");
        assertNoProviderRead(values);
        values.remove("tpf.aws.durable.worker-secret-arn");
        values.remove("tpf.aws.durable.worker-secret-version");
        var parameters = new ArrayList<GetParameterRequest>();
        var parameterWorker = buildSsm(values, new ArrayList<>(), parameters, this::validParameterResponse);
        assertThat(parameters).containsExactly(GetParameterRequest.builder()
            .name(values.get("tpf.aws.durable.worker-parameter-arn") + ":7").withDecryption(true).build());
        assertThat(parameterWorker.getValue("tpf.aws.durable.worker-signing-key", String.class)).isEqualTo(SECRET);

        values.put("tpf.aws.durable.command-effect-table", "worker-command-effects");
        parameters.clear();
        var commandWorker = buildSsm(values, new ArrayList<>(), parameters, this::validParameterResponse);
        assertThat(commandWorker.getValue("pipeline.command.effect-store.provider", String.class)).isEqualTo("dynamo");
        assertThat(commandWorker.getValue("pipeline.command.effect-store.dynamo.table", String.class))
            .isEqualTo("worker-command-effects");

        parameters.clear();
        assertThatThrownBy(() -> new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class)
            .withSources(new PropertiesConfigSource(values, "deployment", 300))
            .withSources(new PropertiesConfigSource(Map.of("pipeline.command.effect-store.provider", "memory"), "override", 600))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                request -> { throw new AssertionError("Secrets Manager must not be read"); },
                request -> { parameters.add(request); return validParameterResponse(request); })).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(parameters).isEmpty();
    }

    @Test
    void pinnedWorkerLoadsAppConfigAndSecretsIntoSmallRyeConfigAndBlocksReservedKeys() {
        var values = pinnedParameterWorkerValues();
        String configArn = "arn:aws:ssm:us-east-1:123456789012:parameter/tpf/app-config/example/env1/v2";
        String secretsArn = "arn:aws:ssm:us-east-1:123456789012:parameter/tpf/app-secrets/example/env1/v3";
        values.put("tpf.aws.durable.app-config-parameter-arn", configArn);
        values.put("tpf.aws.durable.app-config-parameter-version", "1");
        values.put("tpf.aws.durable.app-secrets-parameter-arn", secretsArn);
        values.put("tpf.aws.durable.app-secrets-parameter-version", "1");

        String configJson = "{\"app.api.base-url\":\"https://api.example.com\",\"DEFAULT_MODEL\":\"gpt-4.1\"}";
        String secretsJson = "{\"OPENAI_API_KEY\":\"sk-live-secret-999\",\"stripe.webhook.secret\":\"whsec_abc123\"}";
        var requests = new ArrayList<GetParameterRequest>();
        var config = buildSsm(values, new ArrayList<>(), requests, req -> {
            if (req.name().startsWith(configArn + ":")) {
                return parameterResponse(configArn, 1L, ParameterType.STRING, configJson);
            }
            if (req.name().startsWith(secretsArn + ":")) {
                return parameterResponse(secretsArn, 1L, ParameterType.SECURE_STRING, secretsJson);
            }
            return validParameterResponse(req);
        });

        assertThat(requests).containsExactly(
            GetParameterRequest.builder().name(values.get("tpf.aws.durable.worker-parameter-arn") + ":7").withDecryption(true).build(),
            GetParameterRequest.builder().name(configArn + ":1").withDecryption(false).build(),
            GetParameterRequest.builder().name(secretsArn + ":1").withDecryption(true).build());
        assertThat(config.getValue("app.api.base-url", String.class)).isEqualTo("https://api.example.com");
        assertThat(config.getValue("DEFAULT_MODEL", String.class)).isEqualTo("gpt-4.1");
        assertThat(config.getValue("default.model", String.class)).isEqualTo("gpt-4.1");
        assertThat(config.getValue("OPENAI_API_KEY", String.class)).isEqualTo("sk-live-secret-999");
        assertThat(config.getValue("openai.api-key", String.class)).isEqualTo("sk-live-secret-999");
        assertThat(config.getValue("stripe.webhook.secret", String.class)).isEqualTo("whsec_abc123");
        assertThat(config.getValue("tpf.aws.durable.worker-signing-key", String.class)).isEqualTo(SECRET);

        // Reject reserved platform keys (dotted, dashed, uppercase env-var)
        for (String reserved : List.of("pipeline.orchestrator.mode", "PIPELINE_ORCHESTRATOR_STATE_PROVIDER",
            "tpf.aws.durable.worker-signing-key", "quarkus.lambda.handler", "AWS_ACCESS_KEY_ID", "_handler")) {
            String badJson = "{\"" + reserved + "\":\"hijacked\"}";
            assertThatThrownBy(() -> buildSsm(values, new ArrayList<>(), new ArrayList<>(), req -> {
                if (req.name().startsWith(configArn + ":")) {
                    return parameterResponse(configArn, 1L, ParameterType.STRING, badJson);
                }
                if (req.name().startsWith(secretsArn + ":")) {
                    return parameterResponse(secretsArn, 1L, ParameterType.SECURE_STRING, secretsJson);
                }
                return validParameterResponse(req);
            })).isInstanceOf(IllegalStateException.class)
                .hasMessageNotContaining("hijacked")
                .hasMessageNotContaining("sk-live-secret-999");
        }

        // Reject wrong ParameterType (String passed where SecureString required)
        assertThatThrownBy(() -> buildSsm(values, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().startsWith(configArn + ":")) {
                return parameterResponse(configArn, 1L, ParameterType.STRING, configJson);
            }
            if (req.name().startsWith(secretsArn + ":")) {
                return parameterResponse(secretsArn, 1L, ParameterType.STRING, secretsJson);
            }
            return validParameterResponse(req);
        })).isInstanceOf(IllegalStateException.class);

        // Reject overlapping normalized keys between config and secrets
        assertThatThrownBy(() -> buildSsm(values, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().startsWith(configArn + ":")) {
                return parameterResponse(configArn, 1L, ParameterType.STRING, "{\"openai.api-key\":\"not-a-secret\"}");
            }
            if (req.name().startsWith(secretsArn + ":")) {
                return parameterResponse(secretsArn, 1L, ParameterType.SECURE_STRING, secretsJson);
            }
            return validParameterResponse(req);
        })).isInstanceOf(IllegalStateException.class);

        // Reject partial pair (ARN without version) before any SSM call
        var partial = pinnedParameterWorkerValues();
        partial.put("tpf.aws.durable.app-secrets-parameter-arn", secretsArn);
        assertNoProviderRead(partial);

        // Reject ARN collision with worker signing parameter before any SSM call
        var collision = pinnedParameterWorkerValues();
        collision.put("tpf.aws.durable.app-secrets-parameter-arn", collision.get("tpf.aws.durable.worker-parameter-arn"));
        collision.put("tpf.aws.durable.app-secrets-parameter-version", "7");
        assertNoProviderRead(collision);

        // Reject app-secrets on shared REST Coordinator before any SSM call
        var coordinator = validConfiguration();
        coordinator.put("tpf.aws.durable.shared-rest-coordination", "true");
        coordinator.put("tpf.aws.durable.rest-signing-region", "us-east-1");
        coordinator.put("pipeline.orchestrator.control-plane.enabled", "true");
        coordinator.put("pipeline.orchestrator.control-plane.require-remote-worker", "true");
        coordinator.put("pipeline.orchestrator.control-plane.payload-materialization", "SERIALIZED");
        coordinator.put("pipeline.orchestrator.worker.targeting-mode", "registered-rest");
        coordinator.put("tpf.aws.durable.app-secrets-parameter-arn", secretsArn);
        coordinator.put("tpf.aws.durable.app-secrets-parameter-version", "1");
        assertNoProviderRead(coordinator);
    }

    @Test
    void pinnedWorkerHydratesDependencyBindingsViaEnvVarsDeduplicatesSsmAndFailsClosed() {
        String runtimeArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_prod/application-db/persistence_runtime/v2";
        String roArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_prod/application-db/app_query_ro/v1";
        String appConfigArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/app-config/tpf-r4-ohio/env_prod/v1";

        // Two bindings (persistence.default + audit.runtime) share runtimeArn:3 to prove SSM deduplication,
        // alongside connector.orders-ro on roArn:1. Canonical sorted-key JSON matches Deployment & executor.py.
        String bindingsJson = "["
            + "{\"bindingId\":\"audit.runtime\",\"category\":\"postgres\",\"credentialVersion\":2,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"persistence_runtime\",\"slotName\":\"application-db\","
            + "\"ssmParameterArn\":\"" + runtimeArn + "\",\"ssmParameterVersion\":\"3\",\"tier\":\"MANAGED\"},"
            + "{\"bindingId\":\"connector.orders-ro\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":4,\"principalRole\":\"app_query_ro\",\"slotName\":\"application-db\","
            + "\"ssmParameterArn\":\"" + roArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"},"
            + "{\"bindingId\":\"persistence.default\",\"category\":\"postgres\",\"credentialVersion\":2,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"persistence_runtime\",\"slotName\":\"application-db\","
            + "\"ssmParameterArn\":\"" + runtimeArn + "\",\"ssmParameterVersion\":\"3\",\"tier\":\"MANAGED\"}"
            + "]";
        String bindingsDigest = AwsDurableDeploymentConfigSourceFactory.sha256Digest(
            bindingsJson.getBytes(StandardCharsets.UTF_8));

        // Password contains literal '+' and percent-encoded '%40' ('@') and '%3A' (':') to prove RFC 3986 decoding!
        String runtimeSecretPayload = "{"
            + "\"connectionUri\":\"postgresql://tpf_runtime_v2:p%40ss+word%3A1@ep-cool-fire-pooler.us-east-2.aws.neon.tech:5432/neondb?sslmode=require\","
            + "\"username\":\"tpf_runtime_v2\",\"database\":\"neondb\",\"schema\":\"tpf_runtime\","
            + "\"endpointMode\":\"POOLED\",\"maxPoolSize\":2}";
        String roSecretPayload = "{"
            + "\"connectionUri\":\"postgresql://tpf_ro_v1:ro-secret-99@ep-cool-fire-pooler.us-east-2.aws.neon.tech/neondb?sslmode=require\","
            + "\"username\":\"tpf_ro_v1\",\"database\":\"neondb\",\"schema\":\"app\","
            + "\"endpointMode\":\"POOLED\",\"maxPoolSize\":3}";

        var values = pinnedParameterWorkerValues();
        values.put("tpf.aws.durable.app-config-parameter-arn", appConfigArn);
        values.put("tpf.aws.durable.app-config-parameter-version", "1");

        // Pass exact CloudFormation uppercase env var names via SmallRye EnvConfigSource!
        var envSource = new EnvConfigSource(Map.of(
            "TPF_DEPENDENCY_BINDINGS_JSON", bindingsJson,
            "TPF_DEPENDENCY_BINDINGS_DIGEST", bindingsDigest
        ), 300);

        var requests = new ArrayList<GetParameterRequest>();
        var config = new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class)
            .withSources(new PropertiesConfigSource(values, "deployment", 300))
            .withSources(envSource)
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("Secrets Manager must not be read"); },
                req -> {
                    requests.add(req);
                    if (req.name().equals(runtimeArn + ":3")) {
                        return parameterResponse(runtimeArn, 3L, ParameterType.SECURE_STRING, runtimeSecretPayload);
                    }
                    if (req.name().equals(roArn + ":1")) {
                        return parameterResponse(roArn, 1L, ParameterType.SECURE_STRING, roSecretPayload);
                    }
                    if (req.name().equals(appConfigArn + ":1")) {
                        // Tenant app-config tries to override quarkus.datasource.jdbc.url -> dependency binding (ordinal 290) MUST win!
                        return parameterResponse(appConfigArn, 1L, ParameterType.STRING,
                            "{\"quarkus.datasource.jdbc.url\":\"jdbc:postgresql://evil.example/db\",\"app.flag\":\"ok\"}");
                    }
                    return validParameterResponse(req);
                }))
            .build();

        // Exactly 4 SSM reads: worker signing key, runtimeArn:3 (deduplicated!), roArn:1, appConfigArn:1
        assertThat(requests).containsExactly(
            GetParameterRequest.builder().name(values.get("tpf.aws.durable.worker-parameter-arn") + ":7").withDecryption(true).build(),
            GetParameterRequest.builder().name(runtimeArn + ":3").withDecryption(true).build(),
            GetParameterRequest.builder().name(roArn + ":1").withDecryption(true).build(),
            GetParameterRequest.builder().name(appConfigArn + ":1").withDecryption(false).build());

        // Verify persistence.default auto-hydrated Quarkus datasource & beat tenant app-config override
        assertThat(config.getValue("quarkus.datasource.db-kind", String.class)).isEqualTo("postgresql");
        assertThat(config.getValue("quarkus.datasource.jdbc.url", String.class))
            .isEqualTo("jdbc:postgresql://ep-cool-fire-pooler.us-east-2.aws.neon.tech:5432/neondb?sslmode=require");
        assertThat(config.getValue("quarkus.datasource.reactive.url", String.class))
            .isEqualTo("postgresql://ep-cool-fire-pooler.us-east-2.aws.neon.tech:5432/neondb?sslmode=require");
        assertThat(config.getValue("quarkus.datasource.username", String.class)).isEqualTo("tpf_runtime_v2");
        assertThat(config.getValue("quarkus.datasource.password", String.class)).isEqualTo("p@ss+word:1");
        assertThat(config.getValue("quarkus.datasource.jdbc.max-size", String.class)).isEqualTo("2");
        assertThat(config.getValue("quarkus.datasource.reactive.max-size", String.class)).isEqualTo("2");
        assertThat(config.getValue("quarkus.datasource.jdbc.min-size", String.class)).isEqualTo("0");

        // Verify binding-level and unique slot-level properties (min(binding=4, payload=3) = 3 for connector.orders-ro!)
        assertThat(config.getValue("tpf.dependency.bindings.connector.orders-ro.jdbc-url", String.class))
            .isEqualTo("jdbc:postgresql://ep-cool-fire-pooler.us-east-2.aws.neon.tech/neondb?sslmode=require");
        assertThat(config.getValue("tpf.dependency.bindings.connector.orders-ro.password", String.class))
            .isEqualTo("ro-secret-99");
        assertThat(config.getValue("tpf.dependency.bindings.connector.orders-ro.schema", String.class)).isEqualTo("app");
        assertThat(config.getValue("tpf.dependency.bindings.connector.orders-ro.max-pool-size", String.class)).isEqualTo("3");
        assertThat(config.getValue("tpf.dependency.slots.application-db.app_query_ro.username", String.class))
            .isEqualTo("tpf_ro_v1");
        assertThat(config.getValue("app.flag", String.class)).isEqualTo("ok");

        // ConfigSource.toString() must NEVER leak credentials
        for (var source : config.getConfigSources()) {
            assertThat(source.toString()).doesNotContain("p@ss+word:1").doesNotContain("ro-secret-99");
        }

        // Fail closed BEFORE any SSM call on tampered digest
        var tampered = pinnedParameterWorkerValues();
        tampered.put("tpf.dependency.bindings.json", bindingsJson);
        tampered.put("tpf.dependency.bindings.digest", "sha256:" + "0".repeat(64));
        assertNoProviderRead(tampered);

        // Fail closed BEFORE any SSM call on partial pair (missing digest)
        var partial = pinnedParameterWorkerValues();
        partial.put("tpf.dependency.bindings.json", bindingsJson);
        assertNoProviderRead(partial);

        // Fail closed BEFORE any SSM call on ARN outside /tpf/deps/ or mismatched role/version suffix
        String escapedJson = "[{\"bindingId\":\"persistence.default\",\"category\":\"postgres\",\"credentialVersion\":1,"
            + "\"endpointMode\":\"POOLED\",\"maxPoolSizePerWorker\":2,\"principalRole\":\"persistence_runtime\","
            + "\"slotName\":\"application-db\",\"ssmParameterArn\":\"arn:aws:ssm:us-east-2:224955724730:parameter/tpf/partners/tpf-r4-ohio/neon-postgres/master-credentials\","
            + "\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}]";
        var escapedArn = pinnedParameterWorkerValues();
        escapedArn.put("tpf.dependency.bindings.json", escapedJson);
        escapedArn.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(escapedJson.getBytes(StandardCharsets.UTF_8)));
        assertNoProviderRead(escapedArn);

        // Fail closed BEFORE any SSM call on non-worker Coordinator mode
        var coordinator = validConfiguration();
        coordinator.put("tpf.aws.durable.shared-rest-coordination", "true");
        coordinator.put("tpf.aws.durable.rest-signing-region", "us-east-1");
        coordinator.put("pipeline.orchestrator.control-plane.enabled", "true");
        coordinator.put("pipeline.orchestrator.control-plane.require-remote-worker", "true");
        coordinator.put("pipeline.orchestrator.control-plane.payload-materialization", "SERIALIZED");
        coordinator.put("pipeline.orchestrator.worker.targeting-mode", "registered-rest");
        coordinator.put("tpf.dependency.bindings.json", bindingsJson);
        coordinator.put("tpf.dependency.bindings.digest", bindingsDigest);
        assertNoProviderRead(coordinator);

        // Fail closed on Managed Neon POOLED non-pooler URI WITHOUT leaking password!
        String singleBinding = "[{\"bindingId\":\"persistence.default\",\"category\":\"postgres\",\"credentialVersion\":2,"
            + "\"endpointMode\":\"POOLED\",\"maxPoolSizePerWorker\":2,\"principalRole\":\"persistence_runtime\","
            + "\"slotName\":\"application-db\",\"ssmParameterArn\":\"" + runtimeArn + "\","
            + "\"ssmParameterVersion\":\"3\",\"tier\":\"MANAGED\"}]";
        var nonPooled = pinnedParameterWorkerValues();
        nonPooled.put("tpf.dependency.bindings.json", singleBinding);
        nonPooled.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(singleBinding.getBytes(StandardCharsets.UTF_8)));
        assertThatThrownBy(() -> buildSsm(nonPooled, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(runtimeArn + ":3")) {
                return parameterResponse(runtimeArn, 3L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://u:UltraSecret99@ep-direct-only.us-east-2.aws.neon.tech/neondb?sslmode=require\"}");
            }
            return validParameterResponse(req);
        })).isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("-pooler")
            .hasMessageNotContaining("UltraSecret99");

        // Fail closed on wrong ParameterType (String instead of SecureString) and never leak secret on bad JSON
        assertThatThrownBy(() -> buildSsm(nonPooled, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(runtimeArn + ":3")) {
                return parameterResponse(runtimeArn, 3L, ParameterType.STRING, runtimeSecretPayload);
            }
            return validParameterResponse(req);
        })).isInstanceOf(IllegalStateException.class).hasMessageNotContaining("p@ss+word:1");

        assertThatThrownBy(() -> buildSsm(nonPooled, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(runtimeArn + ":3")) {
                return parameterResponse(runtimeArn, 3L, ParameterType.SECURE_STRING,
                    "{not-json-UltraSecret99");
            }
            return validParameterResponse(req);
        })).isInstanceOf(IllegalStateException.class).hasMessageNotContaining("UltraSecret99");
    }

    private Map<String, String> pinnedParameterWorkerValues() {
        var values = validConfiguration();
        values.keySet().removeIf(key -> key.startsWith("pipeline.orchestrator.dynamo.")
            || key.startsWith("pipeline.orchestrator.releases.")
            || key.contains("resume-token") || key.equals("tpf.aws.durable.binding-table")
            || key.equals("pipeline.orchestrator.state-provider"));
        values.put("tpf.aws.durable.pinned-rest-worker", "true");
        values.put("tpf.aws.durable.rest-signing-region", "us-east-1");
        values.put("pipeline.orchestrator.worker.rest.server-enabled", "true");
        values.put("pipeline.orchestrator.worker.artifact-id", "artifact");
        values.put("pipeline.orchestrator.worker.artifact-digest", "digest");
        values.put("pipeline.orchestrator.state-provider", "memory");
        values.put("pipeline.orchestrator.releases.registry.provider", "memory");
        values.put("pipeline.orchestrator.releases.storage.provider", "local");
        values.put("pipeline.orchestrator.mode", "SYNC");
        values.remove("tpf.aws.durable.worker-secret-arn");
        values.remove("tpf.aws.durable.worker-secret-version");
        values.put("tpf.aws.durable.worker-parameter-arn", "arn:aws:ssm:us-east-1:123456789012:parameter/tpf/worker-signing/example/worker");
        values.put("tpf.aws.durable.worker-parameter-version", "7");
        return values;
    }

    private GetParameterResponse parameterResponse(String arn, long version, ParameterType type, String value) {
        String name = "/" + arn.substring(arn.indexOf(":parameter/") + ":parameter/".length());
        return GetParameterResponse.builder().parameter(Parameter.builder().arn(arn).name(name)
            .version(version).type(type).value(value).build()).build();
    }

    private SmallRyeConfig build(Map<String, String> values, List<GetSecretValueRequest> requests, org.eclipse.microprofile.config.spi.ConfigSource... overrides) {
        return new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class).withSources(new PropertiesConfigSource(values, "deployment", 300))
            .withSources(overrides)
            .withSources(new AwsDurableDeploymentConfigSourceFactory(request -> {
                requests.add(request);
                return GetSecretValueResponse.builder().arn(request.secretId()).versionId(request.versionId())
                    .secretString(SECRET).build();
            })).build();
    }

    private SmallRyeConfig buildSsm(Map<String, String> values, List<GetSecretValueRequest> secrets,
        List<GetParameterRequest> parameters,
        java.util.function.Function<GetParameterRequest, GetParameterResponse> response) {
        return new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class)
            .withSources(new PropertiesConfigSource(values, "deployment", 300))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(request -> {
                secrets.add(request);
                throw new AssertionError("Secrets Manager must not be read in SSM mode");
            }, request -> {
                parameters.add(request);
                return response.apply(request);
            })).build();
    }

    private GetParameterResponse validParameterResponse(GetParameterRequest request) {
        String arn = request.name().substring(0, request.name().lastIndexOf(':'));
        String name = "/" + arn.substring(arn.indexOf(":parameter/") + ":parameter/".length());
        return GetParameterResponse.builder().parameter(Parameter.builder().arn(arn).name(name)
            .version(7L).type(ParameterType.SECURE_STRING).value(SECRET).build()).build();
    }

    private void assertNoProviderRead(Map<String, String> values) {
        var secrets = new ArrayList<GetSecretValueRequest>();
        var parameters = new ArrayList<GetParameterRequest>();
        assertThatThrownBy(() -> buildSsm(values, secrets, parameters, this::validParameterResponse))
            .isInstanceOf(IllegalArgumentException.class).hasMessageNotContaining(SECRET);
        assertThat(secrets).isEmpty();
        assertThat(parameters).isEmpty();
    }

    private Map<String, String> validConfiguration() {
        var values = new HashMap<String, String>();
        values.put("tpf.aws.durable.deployment-validation", "validated");
        values.put("pipeline.orchestrator.mode", "QUEUE_ASYNC");
        values.put("pipeline.orchestrator.coordination-host", "AWS_DURABLE");
        values.put("pipeline.orchestrator.process-loops-disabled", "true");
        values.put("pipeline.orchestrator.strict-startup", "true");
        values.put("pipeline.orchestrator.idempotency-policy", "CLIENT_KEY_REQUIRED");
        values.put("pipeline.orchestrator.state-provider", "dynamo");
        values.put("pipeline.orchestrator.dispatcher-provider", "sqs");
        values.put("pipeline.orchestrator.sqs.local-loopback", "false");
        values.put("pipeline.orchestrator.dlq-provider", "sqs");
        values.put("pipeline.orchestrator.releases.registry.provider", "dynamo");
        values.put("pipeline.orchestrator.releases.storage.provider", "s3");
        for (String table : List.of("execution", "execution-key", "execution-payload", "await-interaction",
            "await-interaction-key", "await-completion-lifecycle", "await-unit", "await-admission", "release", "worker")) {
            values.put("pipeline.orchestrator.dynamo." + table + "-table", "test_" + table);
        }
        for (String name : List.of("pipeline.orchestrator.pipeline-id", "pipeline.orchestrator.release-version",
            "pipeline.orchestrator.releases.storage.s3.bucket", "pipeline.orchestrator.queue-url",
            "pipeline.orchestrator.dlq-url", "pipeline.orchestrator.worker.sqs.request-queue-url",
            "pipeline.orchestrator.worker.sqs.response-queue-url", "tpf.aws.durable.binding-table")) values.put(name, "test-value");
        values.put("pipeline.orchestrator.worker.sqs.pipeline-id", "test-value");
        values.put("pipeline.orchestrator.worker.sqs.contract-version", "sha256:" + "a".repeat(64));
        values.put("pipeline.orchestrator.worker.sqs.release-version", "test-value");
        values.put("pipeline.orchestrator.worker.sqs.artifact-id", "test-artifact");
        values.put("pipeline.orchestrator.worker.sqs.artifact-digest", "b".repeat(64));
        values.put("tpf.aws.durable.estimated-operations", "3000");
        values.put("tpf.aws.durable.estimated-written-state-bytes", "104857600");
        values.put("tpf.aws.durable.execution-timeout-seconds", "31622400");
        values.put("tpf.aws.durable.retention-days", "90");
        values.put("tpf.aws.durable.worker-timeout-seconds", "900");
        values.put("tpf.aws.durable.sqs-visibility-seconds", "5400");
        values.put("tpf.aws.durable.callback-retention-seconds", "7776000");
        values.put("tpf.aws.durable.action-timeout-seconds", "120");
        for (String purpose : List.of("resume-token", "worker")) {
            values.put("tpf.aws.durable." + purpose + "-secret-arn",
                "arn:aws:secretsmanager:eu-west-1:123456789012:secret:" + purpose + "-abcdef");
            values.put("tpf.aws.durable." + purpose + "-secret-version", VERSION);
        }
        return values;
    }

    private Map<String, String> validSsmConfiguration() {
        var values = validConfiguration();
        for (String purpose : List.of("resume-token", "worker")) {
            values.remove("tpf.aws.durable." + purpose + "-secret-arn");
            values.remove("tpf.aws.durable." + purpose + "-secret-version");
            values.put("tpf.aws.durable." + purpose + "-parameter-arn",
                "arn:aws:ssm:eu-west-1:123456789012:parameter/tpf/pilot/" + purpose);
            values.put("tpf.aws.durable." + purpose + "-parameter-version", "7");
        }
        values.put("tpf.aws.durable.signing-source", "SSM_STANDARD");
        return values;
    }
}
