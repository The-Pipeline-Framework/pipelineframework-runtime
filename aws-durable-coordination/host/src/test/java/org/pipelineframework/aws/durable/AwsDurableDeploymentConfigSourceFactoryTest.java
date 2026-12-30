package org.pipelineframework.aws.durable;

import java.io.ByteArrayInputStream;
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
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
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
        "tpf.aws.durable.command-effect-table", "tpf.aws.durable.query-capture-table", "tpf.aws.durable.shared-circuit-table", "tpf.aws.durable.resume-token-secret-arn", "tpf.aws.durable.worker-secret-arn",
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
        "tpf.aws.durable.shared-circuit-table, test-shared-circuits",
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

        // Coordinator-brokered CommandEffectStore cannot be combined with a direct DynamoDB command-effect-table.
        parameters.clear();
        assertThatThrownBy(() -> new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class)
            .withSources(new PropertiesConfigSource(values, "deployment", 300))
            .withSources(new PropertiesConfigSource(Map.of("pipeline.command.effect-store.provider", "coordinator"), "app", 250))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                request -> { throw new AssertionError("Secrets Manager must not be read"); },
                request -> { parameters.add(request); return validParameterResponse(request); })).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(parameters).isEmpty();

        // Pinned worker with coordinator provider and zero DynamoDB table config validates cleanly.
        values.remove("tpf.aws.durable.command-effect-table");
        values.put("pipeline.command.effect-store.provider", "coordinator");
        parameters.clear();
        var coordinatorWorker = buildSsm(values, new ArrayList<>(), parameters, this::validParameterResponse);
        assertThat(coordinatorWorker.getValue("pipeline.command.effect-store.provider", String.class))
            .isEqualTo("coordinator");
    }

    @Test
    void dualSpiRegistrationPreservesCompactConfigurationWithoutDuplicateSigningKeyReads() {
        var values = new HashMap<String, String>();
        values.put("tpf.aws.durable.pinned-rest-worker", "true");
        values.put("tpf.aws.durable.rest-signing-region", "us-east-1");
        values.put("tpf.aws.durable.worker-parameter-arn",
            "arn:aws:ssm:us-east-1:123456789012:parameter/tpf/worker-signing/example/worker");
        values.put("tpf.aws.durable.worker-parameter-version", "7");
        values.put("pipeline.orchestrator.worker.rest.server-enabled", "true");
        values.put("pipeline.orchestrator.worker.artifact-id", "artifact");
        values.put("pipeline.orchestrator.worker.artifact-digest", "digest");
        values.put("tpf.aws.durable.configuration", """
            {"mode":"SYNC","process-loops-disabled":"true","state-provider":"memory",\
            "releases.registry.provider":"memory","releases.storage.provider":"local",\
            "pipeline-id":"compact-orders","release-version":"2.0.0"}""");

        var parameters = new ArrayList<GetParameterRequest>();
        var config = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withSources(new PropertiesConfigSource(values, "deployment", 300))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                request -> { throw new AssertionError("Secrets Manager must not be read"); },
                request -> { parameters.add(request); return validParameterResponse(request); },
                true))
            .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                request -> { throw new AssertionError("Secrets Manager must not be read"); },
                request -> { parameters.add(request); return validParameterResponse(request); }))
            .build();

        assertThat(parameters).containsExactly(GetParameterRequest.builder()
            .name(values.get("tpf.aws.durable.worker-parameter-arn") + ":7").withDecryption(true).build());
        assertThat(config.getValue("pipeline.orchestrator.mode", String.class)).isEqualTo("SYNC");
        assertThat(config.getValue("pipeline.orchestrator.pipeline-id", String.class)).isEqualTo("compact-orders");
        assertThat(config.getValue("pipeline.orchestrator.release-version", String.class)).isEqualTo("2.0.0");
        assertThat(config.getValue("tpf.aws.durable.worker-signing-key", String.class)).isEqualTo(SECRET);
    }

    @Test
    void sharedRestMapsOptionalCoordinatorCommandEffectTableWithoutForcingDynamoStoreProvider() {
        var values = validSsmConfiguration();
        values.put("tpf.aws.durable.shared-rest-coordination", "true");
        values.put("tpf.aws.durable.refreshable-rest-targets", "true");
        values.put("tpf.aws.durable.rest-signing-region", "us-east-2");
        values.put("tpf.aws.durable.rest-target-key", "tpf/rest-targets/shared.properties");
        values.put("tpf.aws.durable.rest-worker-parameter-arn-prefix", "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/worker-signing/shared/");
        values.put("pipeline.orchestrator.control-plane.enabled", "true");
        values.put("pipeline.orchestrator.control-plane.require-remote-worker", "true");
        values.put("pipeline.orchestrator.control-plane.payload-materialization", "SERIALIZED");
        values.put("pipeline.orchestrator.worker.targeting-mode", "registered-rest");
        values.remove("tpf.aws.durable.worker-parameter-arn");
        values.remove("tpf.aws.durable.worker-parameter-version");
        values.remove("tpf.aws.durable.signing-source");
        values.put("tpf.aws.durable.command-effect-table", "tpf-r4-ohio-command-effects");

        var parameters = new ArrayList<GetParameterRequest>();
        var config = buildSsm(values, new ArrayList<>(), parameters, this::validParameterResponse);
        assertThat(config.getValue("pipeline.command.effect-store.coordinator.table", String.class))
            .isEqualTo("tpf-r4-ohio-command-effects");
        assertThat(config.getOptionalValue("pipeline.command.effect-store.provider", String.class)).isEmpty();

        // Invalid table name fails closed before reading SSM.
        values.put("tpf.aws.durable.command-effect-table", "bad table!");
        assertNoProviderRead(values);
    }

    @Test
    void pinsOptionalSharedCircuitTableInSingleAndSharedRestModesAndRejectsConflicts() {
        var values = validConfiguration();
        values.put("tpf.aws.durable.shared-circuit-table", "test-shared-circuits");
        var requests = new ArrayList<GetSecretValueRequest>();
        var config = build(values, requests);
        assertThat(config.getValue("pipeline.resilience.shared.dynamo-table", String.class))
            .isEqualTo("test-shared-circuits");
        assertThat(config.getValue("pipeline.orchestrator.max-circuit-deferral", String.class))
            .isEqualTo("PT15M");
        assertThat(requests).hasSize(2);

        // Explicit operator override for max-circuit-deferral is honored.
        values.put("pipeline.orchestrator.max-circuit-deferral", "PT20M");
        requests.clear();
        var customDeferralConfig = build(values, requests);
        assertThat(customDeferralConfig.getValue("pipeline.orchestrator.max-circuit-deferral", String.class))
            .isEqualTo("PT20M");
        values.remove("pipeline.orchestrator.max-circuit-deferral");

        requests.clear();
        var override = new PropertiesConfigSource(
            Map.of("pipeline.resilience.shared.dynamo-table", "other-table"), "override", 900);
        assertThatThrownBy(() -> build(values, requests, override)).isInstanceOf(IllegalArgumentException.class);
        assertThat(requests).isEmpty();

        values.put("tpf.aws.durable.shared-circuit-table", "bad/table");
        requests.clear();
        assertThatThrownBy(() -> build(values, requests)).isInstanceOf(IllegalArgumentException.class);
        assertThat(requests).isEmpty();

        var shared = validSsmConfiguration();
        shared.put("tpf.aws.durable.shared-rest-coordination", "true");
        shared.put("tpf.aws.durable.refreshable-rest-targets", "true");
        shared.put("tpf.aws.durable.rest-signing-region", "us-east-2");
        shared.put("tpf.aws.durable.rest-target-key", "tpf/rest-targets/shared.properties");
        shared.put("tpf.aws.durable.rest-worker-parameter-arn-prefix", "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/worker-signing/shared/");
        shared.put("pipeline.orchestrator.control-plane.enabled", "true");
        shared.put("pipeline.orchestrator.control-plane.require-remote-worker", "true");
        shared.put("pipeline.orchestrator.control-plane.payload-materialization", "SERIALIZED");
        shared.put("pipeline.orchestrator.worker.targeting-mode", "registered-rest");
        shared.remove("tpf.aws.durable.worker-parameter-arn");
        shared.remove("tpf.aws.durable.worker-parameter-version");
        shared.remove("tpf.aws.durable.signing-source");
        shared.put("tpf.aws.durable.shared-circuit-table", "tpf-r4-ohio-shared-circuits");

        var parameters = new ArrayList<GetParameterRequest>();
        var sharedConfig = buildSsm(shared, new ArrayList<>(), parameters, this::validParameterResponse);
        assertThat(sharedConfig.getValue("pipeline.resilience.shared.dynamo-table", String.class))
            .isEqualTo("tpf-r4-ohio-shared-circuits");
        assertThat(sharedConfig.getValue("pipeline.orchestrator.max-circuit-deferral", String.class))
            .isEqualTo("PT15M");

        // Read-only host mode forbids shared-circuit-table before any provider read.
        var readOnly = new HashMap<String, String>();
        readOnly.put("pipeline.host.read-only", "true");
        readOnly.put("tpf.aws.durable.shared-circuit-table", "tpf-r4-ohio-shared-circuits");
        var readOnlyRequests = new ArrayList<GetSecretValueRequest>();
        assertThatThrownBy(() -> build(readOnly, readOnlyRequests))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Read-only host mode forbids tpf.aws.durable.shared-circuit-table");
        assertThat(readOnlyRequests).isEmpty();
        assertNoProviderRead(readOnly);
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
        assertThat(config.getValue("quarkus.http.host", String.class)).isEqualTo("0.0.0.0");

        // Pinned REST worker overrides lower-ordinal loopback quarkus.http.host=127.0.0.1 so
        // Quarkus 4 accepts external AWS Lambda Function URL Host headers.
        var loopbackOverride = new SmallRyeConfigBuilder()
            .withSources(
                new PropertiesConfigSource(Map.of("quarkus.http.host", "127.0.0.1"), "app-defaults", 250),
                new PropertiesConfigSource(values, "test", 100))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("Secrets Manager must not be read"); },
                req -> {
                    if (req.name().startsWith(configArn + ":")) {
                        return parameterResponse(configArn, 1L, ParameterType.STRING, configJson);
                    }
                    if (req.name().startsWith(secretsArn + ":")) {
                        return parameterResponse(secretsArn, 1L, ParameterType.SECURE_STRING, secretsJson);
                    }
                    return validParameterResponse(req);
                }))
            .build();
        assertThat(loopbackOverride.getValue("quarkus.http.host", String.class)).isEqualTo("0.0.0.0");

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
    void pinnedWorkerAppConfigAndSecretsResolveEnvVarsAndPreserveExpressionsWithDefaultInterceptors() {
        String workerArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/pilot/worker-key";
        String configArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/app-config/tpf-r4-ohio/env_abc/v2";
        String secretsArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/app-secrets/tpf-r4-ohio/env_abc/v1";

        var env = new java.util.LinkedHashMap<String, String>();
        env.put("PIPELINE_ORCHESTRATOR_MODE", "SYNC");
        env.put("PIPELINE_ORCHESTRATOR_PROCESS_LOOPS_DISABLED", "true");
        env.put("PIPELINE_ORCHESTRATOR_STATE_PROVIDER", "memory");
        env.put("PIPELINE_ORCHESTRATOR_RELEASES_REGISTRY_PROVIDER", "memory");
        env.put("PIPELINE_ORCHESTRATOR_RELEASES_STORAGE_PROVIDER", "local");
        env.put("PIPELINE_ORCHESTRATOR_WORKER_REST_SERVER_ENABLED", "true");
        env.put("PIPELINE_ORCHESTRATOR_WORKER_ARTIFACT_ID", "worker-app");
        env.put("PIPELINE_ORCHESTRATOR_WORKER_ARTIFACT_DIGEST", "sha256:0123456789abcdef");
        env.put("TPF_AWS_DURABLE_REST_SIGNING_REGION", "us-east-2");
        env.put("TPF_AWS_DURABLE_PINNED_REST_WORKER", "true");
        env.put("TPF_AWS_DURABLE_WORKER_PARAMETER_ARN", workerArn);
        env.put("TPF_AWS_DURABLE_WORKER_PARAMETER_VERSION", "7");
        env.put("TPF_AWS_DURABLE_APP_CONFIG_PARAMETER_ARN", configArn);
        env.put("TPF_AWS_DURABLE_APP_CONFIG_PARAMETER_VERSION", "1");
        env.put("TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_ARN", secretsArn);
        env.put("TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_VERSION", "1");
        env.put("SENTINEL_EXPANDED", "MUST_NOT_EXPAND");

        for (String literalSecret : List.of(
            "base64-pem-body==",
            "literal-${SENTINEL_EXPANDED}-token",
            "literal-${missing.unreferenced.prop}-token",
            "prefix\\slash-${SENTINEL_EXPANDED}-\\tail",
            "escaped\\${SENTINEL_EXPANDED}-end",
            "plain\\backslash\\no-expr",
            "double$$dollar-no-expr"
        )) {
            String escapedJsonSecret = literalSecret.replace("\\", "\\\\").replace("\"", "\\\"");
            String configJson = "{\"APP_SERVICE_ID\":\"6386037\",\"app.template.expr\":\"val-${SENTINEL_EXPANDED}\"}";
            String secretsJson = "{\"APP_PRIVATE_KEY_BASE64\":\"" + escapedJsonSecret + "\"}";

            var requests = new ArrayList<GetParameterRequest>();
            var config = new SmallRyeConfigBuilder()
                .addDefaultInterceptors()
                .withSources(new io.smallrye.config.EnvConfigSource(env, 300))
                .withSources(new AwsDurableDeploymentConfigSourceFactory(
                    req -> { throw new AssertionError("Secrets Manager must not be read"); },
                    req -> {
                        requests.add(req);
                        if (req.name().equals(configArn + ":1")) {
                            return parameterResponse(configArn, 1L, ParameterType.STRING, configJson);
                        }
                        if (req.name().equals(secretsArn + ":1")) {
                            return parameterResponse(secretsArn, 1L, ParameterType.SECURE_STRING, secretsJson);
                        }
                        return parameterResponse(workerArn, 7L, ParameterType.SECURE_STRING, SECRET);
                    }))
                .build();

            assertThat(requests).containsExactly(
                GetParameterRequest.builder().name(workerArn + ":7").withDecryption(true).build(),
                GetParameterRequest.builder().name(configArn + ":1").withDecryption(false).build(),
                GetParameterRequest.builder().name(secretsArn + ":1").withDecryption(true).build());
            assertThat(config.getValue("app.service-id", String.class)).isEqualTo("6386037");
            assertThat(config.getValue("APP_SERVICE_ID", String.class)).isEqualTo("6386037");
            assertThat(config.getValue("app.template.expr", String.class)).isEqualTo("val-${SENTINEL_EXPANDED}");
            assertThat(config.getValue("app.private-key-base64", String.class))
                .as("secret should round-trip verbatim for %s", literalSecret)
                .isEqualTo(literalSecret);
            assertThat(config.getValue("APP_PRIVATE_KEY_BASE64", String.class)).isEqualTo(literalSecret);
        }

        // Unreadable bound ARN fails closed without attaching AWS exception text or secret context
        assertThatThrownBy(() -> new SmallRyeConfigBuilder()
            .addDefaultInterceptors()
            .withSources(new io.smallrye.config.EnvConfigSource(env, 300))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("Secrets Manager must not be read"); },
                req -> {
                    if (req.name().equals(secretsArn + ":1")) {
                        throw new RuntimeException("AccessDeniedException for secret-context-leak");
                    }
                    if (req.name().equals(configArn + ":1")) {
                        return parameterResponse(configArn, 1L, ParameterType.STRING, "{\"APP_SERVICE_ID\":\"6386037\"}");
                    }
                    return parameterResponse(workerArn, 7L, ParameterType.SECURE_STRING, SECRET);
                }))
            .build())
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Pinned application parameter could not be loaded")
            .hasMessageNotContaining("secret-context-leak");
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

    @Test
    void pinnedWorkerSupportsByodNonPostgresCategoriesPrecedenceAndRejectsAllEdgeCases() {
        String byodArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_prod/customer-pg/persistence_runtime/v1";
        String redisArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_prod/app-cache/cache_runtime/v1";
        String appSecretsArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/app-secrets/tpf-r4-ohio/env_prod/v1";

        // 1. BYOD postgres (no username/schema fields in payload, IPv6 host, non-Neon host) + non-postgres cache.redis (with username)
        String mixedBindingsJson = "["
            + "{\"bindingId\":\"cache.primary\",\"category\":\"cache.redis\",\"credentialVersion\":1,\"endpointMode\":\"DIRECT\","
            + "\"maxPoolSizePerWorker\":4,\"principalRole\":\"cache_runtime\",\"slotName\":\"app-cache\","
            + "\"ssmParameterArn\":\"" + redisArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"},"
            + "{\"bindingId\":\"customer.db\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"persistence_runtime\",\"slotName\":\"customer-pg\","
            + "\"ssmParameterArn\":\"" + byodArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"BYOD\"}"
            + "]";
        String mixedDigest = AwsDurableDeploymentConfigSourceFactory.sha256Digest(
            mixedBindingsJson.getBytes(StandardCharsets.UTF_8));

        var values = pinnedParameterWorkerValues();
        values.put("tpf.dependency.bindings.json", mixedBindingsJson);
        values.put("tpf.dependency.bindings.digest", mixedDigest);
        values.put("tpf.aws.durable.app-secrets-parameter-arn", appSecretsArn);
        values.put("tpf.aws.durable.app-secrets-parameter-version", "1");

        var config = buildSsm(values, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(byodArn + ":1")) {
                return parameterResponse(byodArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgres://byod_user:byod+pw%2F1@[2001:db8::1]:5432/appdb?sslmode=require\","
                        + "\"database\":\"appdb\",\"endpointMode\":\"POOLED\",\"maxPoolSize\":2}");
            }
            if (req.name().equals(redisArn + ":1")) {
                return parameterResponse(redisArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"rediss://acl_user:redis_tok@redis.example.com:6379/0\","
                        + "\"username\":\"acl_user\",\"database\":\"0\",\"endpointMode\":\"DIRECT\",\"maxPoolSize\":4}");
            }
            if (req.name().equals(appSecretsArn + ":1")) {
                return parameterResponse(appSecretsArn, 1L, ParameterType.SECURE_STRING,
                    "{\"EXTERNAL_API_KEY\":\"ext-secret-1\"}");
            }
            return validParameterResponse(req);
        });

        // Sole writable Postgres binding (persistence_runtime) auto-hydrates quarkus.datasource.* regardless of bindingId
        assertThat(config.getValue("quarkus.datasource.jdbc.url", String.class))
            .isEqualTo("jdbc:postgresql://[2001:db8::1]:5432/appdb?sslmode=require");
        assertThat(config.getValue("quarkus.datasource.reactive.url", String.class))
            .isEqualTo("postgresql://[2001:db8::1]:5432/appdb?sslmode=require");
        // BYOD IPv6 postgres decoded cleanly with literal '+' and '%2F' -> '/'
        assertThat(config.getValue("tpf.dependency.bindings.customer.db.jdbc-url", String.class))
            .isEqualTo("jdbc:postgresql://[2001:db8::1]:5432/appdb?sslmode=require");
        assertThat(config.getValue("tpf.dependency.bindings.customer.db.username", String.class)).isEqualTo("byod_user");
        assertThat(config.getValue("tpf.dependency.bindings.customer.db.password", String.class)).isEqualTo("byod+pw/1");
        assertThat(AwsDurableDeploymentConfigSourceFactory.percentDecodeUriComponent("\uD83D\uDE00%21+"))
            .isEqualTo("\uD83D\uDE00!+");
        // Non-postgres cache.redis exposes username, database, and connection-uri
        assertThat(config.getValue("tpf.dependency.bindings.cache.primary.username", String.class)).isEqualTo("acl_user");
        assertThat(config.getValue("tpf.dependency.bindings.cache.primary.database", String.class)).isEqualTo("0");
        assertThat(config.getValue("tpf.dependency.bindings.cache.primary.connection-uri", String.class))
            .isEqualTo("rediss://acl_user:redis_tok@redis.example.com:6379/0");
        assertThat(config.getValue("EXTERNAL_API_KEY", String.class)).isEqualTo("ext-secret-1");

        // 2. Ordinal 290 (dependency bindings) overrides ordinal 280 (app-secrets) AND omits slot alias when 2 bindings share (slot, role)
        String sharedArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_prod/application-db/persistence_runtime/v1";
        String sharedJson = "["
            + "{\"bindingId\":\"audit.db\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"DIRECT\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"persistence_runtime\",\"slotName\":\"application-db\","
            + "\"ssmParameterArn\":\"" + sharedArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"},"
            + "{\"bindingId\":\"persistence.default\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"DIRECT\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"persistence_runtime\",\"slotName\":\"application-db\","
            + "\"ssmParameterArn\":\"" + sharedArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}"
            + "]";
        var sharedValues = pinnedParameterWorkerValues();
        sharedValues.put("tpf.dependency.bindings.json", sharedJson);
        sharedValues.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(sharedJson.getBytes(StandardCharsets.UTF_8)));
        sharedValues.put("tpf.aws.durable.app-secrets-parameter-arn", appSecretsArn);
        sharedValues.put("tpf.aws.durable.app-secrets-parameter-version", "1");

        var sharedCfg = buildSsm(sharedValues, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(sharedArn + ":1")) {
                // Managed Neon DIRECT mode allowed when BOTH binding and payload declare DIRECT
                return parameterResponse(sharedArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://:direct_pw@ep-direct.us-east-2.aws.neon.tech:5432/neondb?sslmode=require\","
                        + "\"username\":\"payload_user\",\"database\":\"neondb\",\"endpointMode\":\"DIRECT\",\"maxPoolSize\":2}");
            }
            if (req.name().equals(appSecretsArn + ":1")) {
                return parameterResponse(appSecretsArn, 1L, ParameterType.SECURE_STRING,
                    "{\"quarkus.datasource.password\":\"spoofed-by-app-secrets\"}");
            }
            return validParameterResponse(req);
        });
        assertThat(sharedCfg.getValue("quarkus.datasource.username", String.class)).isEqualTo("payload_user");
        assertThat(sharedCfg.getValue("quarkus.datasource.password", String.class)).isEqualTo("direct_pw");
        assertThat(sharedCfg.getOptionalValue("tpf.dependency.slots.application-db.persistence_runtime.username", String.class)).isEmpty();

        // Explicit space password (%20) is preserved (not omitted via isBlank) and overrides app-secrets
        var spacePwCfg = buildSsm(sharedValues, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(sharedArn + ":1")) {
                return parameterResponse(sharedArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://u:%20@ep-direct.us-east-2.aws.neon.tech:5432/neondb?sslmode=require\","
                        + "\"endpointMode\":\"DIRECT\",\"maxPoolSize\":2}");
            }
            if (req.name().equals(appSecretsArn + ":1")) {
                return parameterResponse(appSecretsArn, 1L, ParameterType.SECURE_STRING,
                    "{\"quarkus.datasource.password\":\"spoofed-by-app-secrets\"}");
            }
            return validParameterResponse(req);
        });
        assertThat(spacePwCfg.getValue("quarkus.datasource.password", String.class)).isEqualTo(" ");
        assertThat(spacePwCfg.getValue("tpf.dependency.bindings.persistence.default.password", String.class)).isEqualTo(" ");

        // 3. Structural & bounds rejections BEFORE any SSM read:
        //    empty array, >12 entries, duplicate bindingId, >4096 bytes, duplicate JSON key,
        //    integer overflow (> Integer.MAX_VALUE), out-of-range maxPoolSizePerWorker (0 & 33),
        //    path traversal ARN, partial digest-only pair, ARN collision with app-secrets
        var thirteen = new StringBuilder("[");
        for (int i = 0; i < 13; i++) {
            if (i > 0) thirteen.append(',');
            thirteen.append("{\"bindingId\":\"b").append(i).append("\",\"category\":\"postgres\",\"credentialVersion\":1,")
                .append("\"endpointMode\":\"POOLED\",\"maxPoolSizePerWorker\":1,\"principalRole\":\"persistence_runtime\",")
                .append("\"slotName\":\"s").append(i).append("\",\"ssmParameterArn\":\"arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/r4/e1/s")
                .append(i).append("/persistence_runtime/v1\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}");
        }
        thirteen.append(']');

        List<String> invalidPayloads = List.of(
            "[]",
            thirteen.toString(),
            "[" + singleBindingEntry("dup", sharedArn, 1, 2) + "," + singleBindingEntry("dup", sharedArn, 1, 2) + "]",
            "[" + singleBindingEntry("a".repeat(120), sharedArn, 1, 2) + "," + singleBindingEntry("b".repeat(120), sharedArn, 1, 2)
                + " ".repeat(4000) + "]",
            "[{\"bindingId\":\"x\",\"bindingId\":\"y\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
                + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"persistence_runtime\",\"slotName\":\"application-db\","
                + "\"ssmParameterArn\":\"" + sharedArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}]",
            "[{\"bindingId\":\"overflow\",\"category\":\"postgres\",\"credentialVersion\":2147483648,\"endpointMode\":\"POOLED\","
                + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"persistence_runtime\",\"slotName\":\"application-db\","
                + "\"ssmParameterArn\":\"" + sharedArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}]",
            "[" + singleBindingEntry("pool0", sharedArn, 1, 0) + "]",
            "[" + singleBindingEntry("pool33", sharedArn, 1, 33) + "]",
            "[" + singleBindingEntry("trav",
                "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/../partners/application-db/persistence_runtime/v1", 1, 2) + "]"
        );
        for (String invalidJson : invalidPayloads) {
            var bad = pinnedParameterWorkerValues();
            bad.put("tpf.dependency.bindings.json", invalidJson);
            bad.put("tpf.dependency.bindings.digest",
                AwsDurableDeploymentConfigSourceFactory.sha256Digest(invalidJson.getBytes(StandardCharsets.UTF_8)));
            assertNoProviderRead(bad);
        }

        // Digest without JSON
        var digestOnly = pinnedParameterWorkerValues();
        digestOnly.put("tpf.dependency.bindings.digest", mixedDigest);
        assertNoProviderRead(digestOnly);

        // Dependency ARN colliding with app-secrets ARN
        var arnCollision = pinnedParameterWorkerValues();
        arnCollision.put("tpf.aws.durable.app-secrets-parameter-arn", sharedArn);
        arnCollision.put("tpf.aws.durable.app-secrets-parameter-version", "1");
        String singleShared = "[" + singleBindingEntry("persistence.default", sharedArn, 1, 2) + "]";
        arnCollision.put("tpf.dependency.bindings.json", singleShared);
        arnCollision.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(singleShared.getBytes(StandardCharsets.UTF_8)));
        assertNoProviderRead(arnCollision);

        // 4. Non-worker modes reject dependency bindings BEFORE any SSM call
        var queueAsync = validConfiguration();
        queueAsync.put("tpf.dependency.bindings.json", singleShared);
        queueAsync.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(singleShared.getBytes(StandardCharsets.UTF_8)));
        assertNoProviderRead(queueAsync);

        var transitionOnly = new HashMap<String, String>();
        transitionOnly.put("tpf.aws.durable.transition-worker-only", "true");
        transitionOnly.put("quarkus.lambda.handler", "aws-durable-transition-worker");
        transitionOnly.put("pipeline.orchestrator.mode", "SYNC");
        transitionOnly.put("pipeline.orchestrator.process-loops-disabled", "true");
        transitionOnly.put("pipeline.orchestrator.pipeline-id", "p1");
        transitionOnly.put("pipeline.orchestrator.release-version", "1");
        transitionOnly.put("pipeline.orchestrator.sqs.region", "us-east-2");
        transitionOnly.put("pipeline.orchestrator.worker.sqs.response-queue-url", "https://sqs.example/q");
        transitionOnly.put("pipeline.orchestrator.worker.sqs.shared-secret-ref", "config:ref");
        transitionOnly.put("tpf.dependency.bindings.json", singleShared);
        transitionOnly.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(singleShared.getBytes(StandardCharsets.UTF_8)));
        assertNoProviderRead(transitionOnly);

        var unvalidated = Map.of(
            "tpf.dependency.bindings.json", singleShared,
            "tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(singleShared.getBytes(StandardCharsets.UTF_8)));
        assertNoProviderRead(new HashMap<>(unvalidated));

        // 5. URI & payload edge cases: trailing-dot Neon bypass, invalid ports (:0, :70000), invalid scheme, missing host/db,
        //    bad percent-encoding, mismatched endpointMode, and SSM transport failure without leaking secrets
        var singleWorker = pinnedParameterWorkerValues();
        singleWorker.put("tpf.dependency.bindings.json", singleShared);
        singleWorker.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(singleShared.getBytes(StandardCharsets.UTF_8)));

        for (String badSecretJson : List.of(
            "{\"connectionUri\":\"postgresql://u:TopSecret88@ep-direct.us-east-2.aws.neon.tech./neondb?sslmode=require\",\"endpointMode\":\"POOLED\"}",
            "{\"connectionUri\":\"postgresql://u:TopSecret88@ep-a-pooler.us-east-2.aws.neon.tech:0/neondb?sslmode=require\"}",
            "{\"connectionUri\":\"postgresql://u:TopSecret88@ep-a-pooler.us-east-2.aws.neon.tech:70000/neondb?sslmode=require\"}",
            "{\"connectionUri\":\"http://u:TopSecret88@db.example.com/neondb\"}",
            "{\"connectionUri\":\"postgresql:///neondb\"}",
            "{\"connectionUri\":\"postgresql://u:TopSecret88@ep-a-pooler.us-east-2.aws.neon.tech/\"}",
            "{\"connectionUri\":\"postgresql://u:bad%ZZ@ep-a-pooler.us-east-2.aws.neon.tech/neondb\"}",
            "{\"connectionUri\":\"postgresql://u:bad%@ep-a-pooler.us-east-2.aws.neon.tech/neondb\"}",
            "{\"connectionUri\":\"postgresql://u:TopSecret88@ep-a-pooler.us-east-2.aws.neon.tech/neondb\",\"endpointMode\":\"DIRECT\"}",
            "{\"connectionUri\":\"postgresql://u:TopSecret88@ep-a-pooler.us-east-2.aws.neon.tech/neondb\",\"endpointMode\":\"BOGUS\"}",
            "{\"connectionUri\":\"postgresql://u:TopSecret88@ep-a-pooler.us-east-2.aws.neon.tech/neondb\",\"maxPoolSize\":9999999999}"
        )) {
            assertThatThrownBy(() -> buildSsm(singleWorker, new ArrayList<>(), new ArrayList<>(), req -> {
                if (req.name().equals(sharedArn + ":1")) {
                    return parameterResponse(sharedArn, 1L, ParameterType.SECURE_STRING, badSecretJson);
                }
                return validParameterResponse(req);
            })).isInstanceOf(IllegalStateException.class)
                .hasMessageNotContaining("TopSecret88");
        }

        // SSM SDK exception & mismatched version must fail closed without leaking AWS error text
        assertThatThrownBy(() -> buildSsm(singleWorker, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(sharedArn + ":1")) {
                throw new RuntimeException("AWS error containing TopSecret88");
            }
            return validParameterResponse(req);
        })).isInstanceOf(IllegalStateException.class).hasMessageNotContaining("TopSecret88");

        assertThatThrownBy(() -> buildSsm(singleWorker, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(sharedArn + ":1")) {
                return parameterResponse(sharedArn, 99L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://u:TopSecret88@ep-a-pooler.us-east-2.aws.neon.tech/neondb\"}");
            }
            return validParameterResponse(req);
        })).isInstanceOf(IllegalStateException.class).hasMessageNotContaining("TopSecret88");
    }

    @Test
    void pinnedWorkerHydratesManagedRedisAndByodObjectStorageAndFailsClosedOnInsecureEndpoints() {
        String redisArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_prod/session-cache/app_cache_rw/v1";
        String s3Arn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_prod/reports-bucket/app_object_rw/v1";
        String appConfigArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/app-config/tpf-r4-ohio/env_prod/v1";

        String bindingsJson = "["
            + "{\"bindingId\":\"cache.default\",\"category\":\"cache.redis\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"app_cache_rw\",\"slotName\":\"session-cache\","
            + "\"ssmParameterArn\":\"" + redisArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"},"
            + "{\"bindingId\":\"storage.reports\",\"category\":\"object-storage\",\"credentialVersion\":1,\"endpointMode\":\"DIRECT\","
            + "\"maxPoolSizePerWorker\":4,\"principalRole\":\"app_object_rw\",\"slotName\":\"reports-bucket\","
            + "\"ssmParameterArn\":\"" + s3Arn + "\",\"ssmParameterVersion\":\"2\",\"tier\":\"BYOD\"}"
            + "]";
        String digest = AwsDurableDeploymentConfigSourceFactory.sha256Digest(bindingsJson.getBytes(StandardCharsets.UTF_8));

        String redisSecret = "{"
            + "\"connectionUri\":\"rediss://tpf_cache_rw_v1:r%40dis+pass@firm-panda-12345.upstash.io:6379/0\","
            + "\"username\":\"tpf_cache_rw_v1\",\"database\":\"0\",\"endpointMode\":\"POOLED\",\"maxPoolSize\":2,"
            + "\"restUrl\":\"https://firm-panda-12345.upstash.io\",\"restToken\":\"AX_upstash_rest_secret_1\"}";
        String s3Secret = "{"
            + "\"endpoint\":\"https://s3.us-east-2.amazonaws.com\",\"bucket\":\"tenant-reports-prod\","
            + "\"region\":\"us-east-2\",\"accessKeyId\":\"AKIAIOSFODNN7EXAMPLE\","
            + "\"secretAccessKey\":\"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\",\"pathStyleAccess\":false,"
            + "\"endpointMode\":\"DIRECT\"}";

        var values = pinnedParameterWorkerValues();
        values.put("tpf.dependency.bindings.json", bindingsJson);
        values.put("tpf.dependency.bindings.digest", digest);
        values.put("tpf.aws.durable.app-config-parameter-arn", appConfigArn);
        values.put("tpf.aws.durable.app-config-parameter-version", "1");

        var config = buildSsm(values, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(redisArn + ":1")) {
                return parameterResponse(redisArn, 1L, ParameterType.SECURE_STRING, redisSecret);
            }
            if (req.name().equals(s3Arn + ":2")) {
                return parameterResponse(s3Arn, 2L, ParameterType.SECURE_STRING, s3Secret);
            }
            if (req.name().equals(appConfigArn + ":1")) {
                // Tenant app-config tries to override quarkus.redis.hosts -> ordinal 290 MUST win!
                return parameterResponse(appConfigArn, 1L, ParameterType.STRING,
                    "{\"quarkus.redis.hosts\":\"redis://evil.example:6379\"}");
            }
            return validParameterResponse(req);
        });

        // cache.default auto-hydrates quarkus.redis.* using effective parts with %2B-safe encoding and beats tenant app-config
        assertThat(config.getValue("quarkus.redis.hosts", String.class))
            .isEqualTo("rediss://tpf_cache_rw_v1:r%40dis%2Bpass@firm-panda-12345.upstash.io:6379/0");
        assertThat(config.getValue("quarkus.redis.max-pool-size", String.class)).isEqualTo("2");
        assertThat(config.getValue("tpf.dependency.bindings.cache.default.host", String.class))
            .isEqualTo("firm-panda-12345.upstash.io");
        assertThat(config.getValue("tpf.dependency.bindings.cache.default.port", String.class)).isEqualTo("6379");
        assertThat(config.getValue("tpf.dependency.bindings.cache.default.tls", String.class)).isEqualTo("true");
        assertThat(config.getValue("tpf.dependency.bindings.cache.default.password", String.class)).isEqualTo("r@dis+pass");
        assertThat(config.getValue("tpf.dependency.bindings.cache.default.rest-url", String.class))
            .isEqualTo("https://firm-panda-12345.upstash.io");
        assertThat(config.getValue("tpf.dependency.bindings.cache.default.rest-token", String.class))
            .isEqualTo("AX_upstash_rest_secret_1");

        // object-storage hydrates endpoint/bucket/region/keys under binding & slot prefixes
        assertThat(config.getValue("tpf.dependency.bindings.storage.reports.endpoint", String.class))
            .isEqualTo("https://s3.us-east-2.amazonaws.com");
        assertThat(config.getValue("tpf.dependency.bindings.storage.reports.bucket", String.class))
            .isEqualTo("tenant-reports-prod");
        assertThat(config.getValue("tpf.dependency.bindings.storage.reports.region", String.class)).isEqualTo("us-east-2");
        assertThat(config.getValue("tpf.dependency.bindings.storage.reports.access-key-id", String.class))
            .isEqualTo("AKIAIOSFODNN7EXAMPLE");
        assertThat(config.getValue("tpf.dependency.bindings.storage.reports.secret-access-key", String.class))
            .isEqualTo("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY");
        assertThat(config.getValue("tpf.dependency.bindings.storage.reports.path-style-access", String.class))
            .isEqualTo("false");
        assertThat(config.getValue("tpf.dependency.slots.reports-bucket.app_object_rw.bucket", String.class))
            .isEqualTo("tenant-reports-prod");

        for (var source : config.getConfigSources()) {
            assertThat(source.toString())
                .doesNotContain("r@dis+pass")
                .doesNotContain("AX_upstash_rest_secret_1")
                .doesNotContain("EXAMPLEKEY");
        }

        // Fail closed on plaintext redis:// for MANAGED Redis without leaking password
        String singleRedis = "[{\"bindingId\":\"cache.default\",\"category\":\"cache.redis\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"app_cache_rw\",\"slotName\":\"session-cache\","
            + "\"ssmParameterArn\":\"" + redisArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}]";
        var badRedis = pinnedParameterWorkerValues();
        badRedis.put("tpf.dependency.bindings.json", singleRedis);
        badRedis.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(singleRedis.getBytes(StandardCharsets.UTF_8)));
        assertThatThrownBy(() -> buildSsm(badRedis, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(redisArn + ":1")) {
                return parameterResponse(redisArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"redis://u:SuperRedisSecret@firm-panda-12345.upstash.io:6379\"}");
            }
            return validParameterResponse(req);
        })).isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("rediss://")
            .hasMessageNotContaining("SuperRedisSecret");

        // Fail closed on http:// object-storage endpoint or invalid bucket without leaking secretAccessKey
        String singleS3 = "[{\"bindingId\":\"storage.reports\",\"category\":\"object-storage\",\"credentialVersion\":1,\"endpointMode\":\"DIRECT\","
            + "\"maxPoolSizePerWorker\":4,\"principalRole\":\"app_object_rw\",\"slotName\":\"reports-bucket\","
            + "\"ssmParameterArn\":\"" + s3Arn + "\",\"ssmParameterVersion\":\"2\",\"tier\":\"BYOD\"}]";
        var badS3 = pinnedParameterWorkerValues();
        badS3.put("tpf.dependency.bindings.json", singleS3);
        badS3.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(singleS3.getBytes(StandardCharsets.UTF_8)));
        for (String invalidS3Json : List.of(
            "{\"endpoint\":\"http://s3.us-east-2.amazonaws.com\",\"bucket\":\"good-bucket\",\"region\":\"us-east-2\",\"accessKeyId\":\"AKIA1\",\"secretAccessKey\":\"UltraS3Secret99\"}",
            "{\"endpoint\":\"https://u:p@s3.us-east-2.amazonaws.com\",\"bucket\":\"good-bucket\",\"region\":\"us-east-2\",\"accessKeyId\":\"AKIA1\",\"secretAccessKey\":\"UltraS3Secret99\"}",
            "{\"endpoint\":\"https://s3.us-east-2.amazonaws.com\",\"bucket\":\"BAD_BUCKET\",\"region\":\"us-east-2\",\"accessKeyId\":\"AKIA1\",\"secretAccessKey\":\"UltraS3Secret99\"}",
            "{\"endpoint\":\"https://s3.us-east-2.amazonaws.com\",\"bucket\":\"bad..bucket\",\"region\":\"us-east-2\",\"accessKeyId\":\"AKIA1\",\"secretAccessKey\":\"UltraS3Secret99\"}",
            "{\"endpoint\":\"https://s3.us-east-2.amazonaws.com\",\"bucket\":\"good-bucket\",\"region\":\"us-east-2\",\"accessKeyId\":\"AKIA1\"}"
        )) {
            assertThatThrownBy(() -> buildSsm(badS3, new ArrayList<>(), new ArrayList<>(), req -> {
                if (req.name().equals(s3Arn + ":2")) {
                    return parameterResponse(s3Arn, 2L, ParameterType.SECURE_STRING, invalidS3Json);
                }
                return validParameterResponse(req);
            })).isInstanceOf(IllegalStateException.class)
                .hasMessageNotContaining("UltraS3Secret99");
        }

        // Fail closed on Redis restUrl with embedded userinfo and verify redacted internal record toString()
        assertThatThrownBy(() -> buildSsm(badRedis, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(redisArn + ":1")) {
                return parameterResponse(redisArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"rediss://u:SuperRedisSecret@firm-panda-12345.upstash.io:6379\",\"restUrl\":\"https://u:SuperRedisSecret@firm-panda-12345.upstash.io\"}");
            }
            return validParameterResponse(req);
        })).isInstanceOf(IllegalStateException.class).hasMessageNotContaining("SuperRedisSecret");

        assertThat(AwsDurableDeploymentConfigSourceFactory.parseDependencyCredentialPayload(s3Secret, "object-storage").toString())
            .doesNotContain("EXAMPLEKEY").doesNotContain("AKIAIOSFODNN7EXAMPLE");

        // Effective Redis username/database overrides and URI-only credentials stay aligned in quarkus.redis.hosts
        var overrideConfig = buildSsm(badRedis, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(redisArn + ":1")) {
                return parameterResponse(redisArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"rediss://:pw+1@cache.example:6379/0\",\"username\":\"acl_user\",\"database\":\"2\"}");
            }
            return validParameterResponse(req);
        });
        assertThat(overrideConfig.getValue("quarkus.redis.hosts", String.class))
            .isEqualTo("rediss://acl_user:pw%2B1@cache.example:6379/2");
        assertThat(overrideConfig.getValue("tpf.dependency.bindings.cache.default.username", String.class))
            .isEqualTo("acl_user");
        assertThat(overrideConfig.getValue("tpf.dependency.bindings.cache.default.database", String.class))
            .isEqualTo("2");

        var uriOnlyConfig = buildSsm(badRedis, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(redisArn + ":1")) {
                return parameterResponse(redisArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"rediss://uri_user:plainPass123@cache.example:6379/1\"}");
            }
            return validParameterResponse(req);
        });
        assertThat(uriOnlyConfig.getValue("quarkus.redis.hosts", String.class))
            .isEqualTo("rediss://uri_user:plainPass123@cache.example:6379/1");
    }

    @Test
    void pinnedWorkerHydratesGenericHttpApiKeyDependenciesAcrossCategoriesAtOrdinal290() {
        String searchArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_prod/web-search/app_search/v1";
        String llmArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_prod/llm-gateway/app_infer/v2";
        String appConfigArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/app-config/tpf-r4-ohio/env_prod/v1";
        String appSecretsArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/app-secrets/tpf-r4-ohio/env_prod/v1";

        String bindingsJson = "["
            + "{\"bindingId\":\"search.default\",\"category\":\"ai.search\",\"credentialVersion\":1,\"endpointMode\":\"DIRECT\","
            + "\"maxPoolSizePerWorker\":4,\"principalRole\":\"app_search\",\"slotName\":\"web-search\","
            + "\"ssmParameterArn\":\"" + searchArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"},"
            + "{\"bindingId\":\"llm.primary\",\"category\":\"ai.llm\",\"credentialVersion\":2,\"endpointMode\":\"DIRECT\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"app_infer\",\"slotName\":\"llm-gateway\","
            + "\"ssmParameterArn\":\"" + llmArn + "\",\"ssmParameterVersion\":\"2\",\"tier\":\"MANAGED\"}"
            + "]";
        String digest = AwsDurableDeploymentConfigSourceFactory.sha256Digest(bindingsJson.getBytes(StandardCharsets.UTF_8));

        String searchSecret = "{"
            + "\"baseUrl\":\"https://api.exa.ai   \","
            + "\"apiKey\":\"exa_live_secret_987654321\","
            + "\"headerName\":\"x-api-key\","
            + "\"authScheme\":null}";
        String llmSecret = "{"
            + "\"baseUrl\":\"https://api.llm.example.com/v1\","
            + "\"apiKey\":\"llm_live_secret_abcdef123\","
            + "\"headerName\":\"Authorization\","
            + "\"authScheme\":\"Bearer\"}";

        var values = pinnedParameterWorkerValues();
        values.put("tpf.dependency.bindings.json", bindingsJson);
        values.put("tpf.dependency.bindings.digest", digest);
        values.put("tpf.aws.durable.app-config-parameter-arn", appConfigArn);
        values.put("tpf.aws.durable.app-config-parameter-version", "1");
        values.put("tpf.aws.durable.app-secrets-parameter-arn", appSecretsArn);
        values.put("tpf.aws.durable.app-secrets-parameter-version", "1");

        // Lower-ordinal sources at 270 and 280 attempt to override hydrated dependency bindings; ordinal 290 must win.
        var lowerConfigOverride = new PropertiesConfigSource(Map.of(
            "tpf.dependency.bindings.search.default.base-url", "https://spoofed-270.example",
            "tpf.dependency.slots.web-search.app_search.header-name", "x-spoofed-270"), "lower-270", 270);
        var lowerSecretOverride = new PropertiesConfigSource(Map.of(
            "tpf.dependency.bindings.search.default.api-key", "spoofed-secret-280",
            "tpf.dependency.bindings.llm.primary.auth-scheme", "Spoofed"), "lower-280", 280);

        var config = new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class)
            .withSources(new PropertiesConfigSource(values, "deployment", 300))
            .withSources(lowerConfigOverride, lowerSecretOverride)
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("Secrets Manager must not be read"); },
                req -> {
                    if (req.name().equals(searchArn + ":1")) {
                        return parameterResponse(searchArn, 1L, ParameterType.SECURE_STRING, searchSecret);
                    }
                    if (req.name().equals(llmArn + ":2")) {
                        return parameterResponse(llmArn, 2L, ParameterType.SECURE_STRING, llmSecret);
                    }
                    if (req.name().equals(appConfigArn + ":1")) {
                        return parameterResponse(appConfigArn, 1L, ParameterType.STRING, "{\"app.search.mode\":\"fast\"}");
                    }
                    if (req.name().equals(appSecretsArn + ":1")) {
                        return parameterResponse(appSecretsArn, 1L, ParameterType.SECURE_STRING, "{\"APP_OTHER_SECRET\":\"other-1\"}");
                    }
                    return validParameterResponse(req);
                }))
            .build();

        // Verify ai.search binding and unique slot alias (baseUrl normalized without trailing whitespace, authScheme omitted)
        assertThat(config.getValue("tpf.dependency.bindings.search.default.base-url", String.class))
            .isEqualTo("https://api.exa.ai");
        assertThat(config.getValue("tpf.dependency.bindings.search.default.api-key", String.class))
            .isEqualTo("exa_live_secret_987654321");
        assertThat(config.getValue("tpf.dependency.bindings.search.default.header-name", String.class))
            .isEqualTo("x-api-key");
        assertThat(config.getOptionalValue("tpf.dependency.bindings.search.default.auth-scheme", String.class))
            .isEmpty();
        assertThat(config.getValue("tpf.dependency.slots.web-search.app_search.base-url", String.class))
            .isEqualTo("https://api.exa.ai");
        assertThat(config.getValue("tpf.dependency.slots.web-search.app_search.api-key", String.class))
            .isEqualTo("exa_live_secret_987654321");
        assertThat(config.getValue("tpf.dependency.slots.web-search.app_search.header-name", String.class))
            .isEqualTo("x-api-key");
        assertThat(config.getOptionalValue("tpf.dependency.slots.web-search.app_search.auth-scheme", String.class))
            .isEmpty();

        // Verify arbitrary ai.llm category with authScheme: Bearer
        assertThat(config.getValue("tpf.dependency.bindings.llm.primary.base-url", String.class))
            .isEqualTo("https://api.llm.example.com/v1");
        assertThat(config.getValue("tpf.dependency.bindings.llm.primary.api-key", String.class))
            .isEqualTo("llm_live_secret_abcdef123");
        assertThat(config.getValue("tpf.dependency.bindings.llm.primary.header-name", String.class))
            .isEqualTo("Authorization");
        assertThat(config.getValue("tpf.dependency.bindings.llm.primary.auth-scheme", String.class))
            .isEqualTo("Bearer");
        assertThat(config.getValue("tpf.dependency.slots.llm-gateway.app_infer.base-url", String.class))
            .isEqualTo("https://api.llm.example.com/v1");
        assertThat(config.getValue("tpf.dependency.slots.llm-gateway.app_infer.api-key", String.class))
            .isEqualTo("llm_live_secret_abcdef123");
        assertThat(config.getValue("tpf.dependency.slots.llm-gateway.app_infer.header-name", String.class))
            .isEqualTo("Authorization");
        assertThat(config.getValue("tpf.dependency.slots.llm-gateway.app_infer.auth-scheme", String.class))
            .isEqualTo("Bearer");

        // Verify ordinal 290 beats app-secrets (280) and app-config (270)
        assertThat(config.getConfigValue("tpf.dependency.bindings.search.default.api-key").getConfigSourceOrdinal())
            .isEqualTo(290);
        assertThat(config.getConfigValue("tpf.dependency.bindings.search.default.api-key").getConfigSourceName())
            .isEqualTo("aws-durable-dependency-bindings");
        assertThat(config.getConfigValue("APP_OTHER_SECRET").getConfigSourceOrdinal()).isEqualTo(280);
        assertThat(config.getConfigValue("app.search.mode").getConfigSourceOrdinal()).isEqualTo(270);

        for (var source : config.getConfigSources()) {
            assertThat(source.toString())
                .doesNotContain("exa_live_secret_987654321")
                .doesNotContain("llm_live_secret_abcdef123");
        }
    }

    @Test
    void pinnedWorkerHydratesHttpApiKeyWithAuthSchemeOmittedHeadersAndByodHttp() {
        String bearerArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_prod/vector-api/app_read/v1";
        String minimalArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_prod/internal-api/app_call/v1";

        String bindingsJson = "["
            + "{\"bindingId\":\"vector.search\",\"category\":\"ai.vector\",\"credentialVersion\":1,\"endpointMode\":\"DIRECT\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"app_read\",\"slotName\":\"vector-api\","
            + "\"ssmParameterArn\":\"" + bearerArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"},"
            + "{\"bindingId\":\"internal.byod\",\"category\":\"custom.saas\",\"credentialVersion\":1,\"endpointMode\":\"DIRECT\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"app_call\",\"slotName\":\"internal-api\","
            + "\"ssmParameterArn\":\"" + minimalArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"BYOD\"}"
            + "]";
        String digest = AwsDurableDeploymentConfigSourceFactory.sha256Digest(bindingsJson.getBytes(StandardCharsets.UTF_8));

        var values = pinnedParameterWorkerValues();
        values.put("tpf.dependency.bindings.json", bindingsJson);
        values.put("tpf.dependency.bindings.digest", digest);

        var config = buildSsm(values, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(bearerArn + ":1")) {
                return parameterResponse(bearerArn, 1L, ParameterType.SECURE_STRING,
                    "{\"baseUrl\":\"https://vectors.example.com:8443/api\",\"apiKey\":\"vec_secret_1\",\"authScheme\":\"Bearer\"}");
            }
            if (req.name().equals(minimalArn + ":1")) {
                return parameterResponse(minimalArn, 1L, ParameterType.SECURE_STRING,
                    "{\"baseUrl\":\"http://internal-api.example.internal:8080\",\"apiKey\":\"byod_secret_2\"}");
            }
            return validParameterResponse(req);
        });

        assertThat(config.getValue("tpf.dependency.bindings.vector.search.base-url", String.class))
            .isEqualTo("https://vectors.example.com:8443/api");
        assertThat(config.getValue("tpf.dependency.bindings.vector.search.api-key", String.class))
            .isEqualTo("vec_secret_1");
        assertThat(config.getOptionalValue("tpf.dependency.bindings.vector.search.header-name", String.class))
            .isEmpty();
        assertThat(config.getValue("tpf.dependency.bindings.vector.search.auth-scheme", String.class))
            .isEqualTo("Bearer");

        assertThat(config.getValue("tpf.dependency.bindings.internal.byod.base-url", String.class))
            .isEqualTo("http://internal-api.example.internal:8080");
        assertThat(config.getValue("tpf.dependency.bindings.internal.byod.api-key", String.class))
            .isEqualTo("byod_secret_2");
        assertThat(config.getOptionalValue("tpf.dependency.bindings.internal.byod.header-name", String.class))
            .isEmpty();
        assertThat(config.getOptionalValue("tpf.dependency.bindings.internal.byod.auth-scheme", String.class))
            .isEmpty();
        assertThat(config.getValue("tpf.dependency.slots.internal-api.app_call.base-url", String.class))
            .isEqualTo("http://internal-api.example.internal:8080");
    }

    @Test
    void httpApiKeyValidationFailsClosedAndNeverLeaksSecrets() {
        String searchArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_prod/web-search/app_search/v1";
        String managedBinding = "[{\"bindingId\":\"search.default\",\"category\":\"ai.search\",\"credentialVersion\":1,"
            + "\"endpointMode\":\"DIRECT\",\"maxPoolSizePerWorker\":2,\"principalRole\":\"app_search\","
            + "\"slotName\":\"web-search\",\"ssmParameterArn\":\"" + searchArn + "\","
            + "\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}]";
        var workerValues = pinnedParameterWorkerValues();
        workerValues.put("tpf.dependency.bindings.json", managedBinding);
        workerValues.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(managedBinding.getBytes(StandardCharsets.UTF_8)));

        String secretKey = "UltraApiKeySecret99";
        List<String> invalidPayloads = List.of(
            // MANAGED rejects plaintext http://
            "{\"baseUrl\":\"http://api.exa.ai\",\"apiKey\":\"" + secretKey + "\",\"headerName\":\"x-api-key\"}",
            // Embedded userinfo
            "{\"baseUrl\":\"https://user:pass@api.exa.ai\",\"apiKey\":\"" + secretKey + "\"}",
            "{\"baseUrl\":\"https://@api.exa.ai\",\"apiKey\":\"" + secretKey + "\"}",
            // Query string or fragment
            "{\"baseUrl\":\"https://api.exa.ai?k=v\",\"apiKey\":\"" + secretKey + "\"}",
            "{\"baseUrl\":\"https://api.exa.ai?\",\"apiKey\":\"" + secretKey + "\"}",
            "{\"baseUrl\":\"https://api.exa.ai#x\",\"apiKey\":\"" + secretKey + "\"}",
            "{\"baseUrl\":\"https://api.exa.ai#\",\"apiKey\":\"" + secretKey + "\"}",
            // Missing host, malformed URI, non-http scheme, bad port, control char in baseUrl
            "{\"baseUrl\":\"https:///v1\",\"apiKey\":\"" + secretKey + "\"}",
            "{\"baseUrl\":\"ftp://api.exa.ai\",\"apiKey\":\"" + secretKey + "\"}",
            "{\"baseUrl\":\"https://api.exa.ai /bad\",\"apiKey\":\"" + secretKey + "\"}",
            "{\"baseUrl\":\"https://api.exa.ai:0\",\"apiKey\":\"" + secretKey + "\"}",
            "{\"baseUrl\":\"https://api.exa.ai:70000\",\"apiKey\":\"" + secretKey + "\"}",
            "{\"baseUrl\":\"https://api.exa.ai\\r\\n\",\"apiKey\":\"" + secretKey + "\"}",
            // Missing or blank apiKey / missing baseUrl / neither connectionUri nor baseUrl+apiKey
            "{\"baseUrl\":\"https://api.exa.ai\",\"headerName\":\"x-api-key\"}",
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"   \"}",
            "{\"apiKey\":\"" + secretKey + "\"}",
            "{\"schema\":\"app\"}",
            // apiKey containing CR, LF, or NUL
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\\r\"}",
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\\n\"}",
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\\r\\nInjected: 1\"}",
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\\u0000\"}",
            // Invalid headerName (spaces, leading space, colon, CR/LF, >64 chars)
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\",\"headerName\":\"x api key\"}",
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\",\"headerName\":\" x-api-key\"}",
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\",\"headerName\":\"   \"}",
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\",\"headerName\":\"x-api-key:\"}",
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\",\"headerName\":\"x-api-key\\r\\n\"}",
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\",\"headerName\":\"" + "a".repeat(65) + "\"}",
            // Invalid authScheme (spaces, colon, CR/LF, >32 chars)
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\",\"authScheme\":\"Bearer token\"}",
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\",\"authScheme\":\"   \"}",
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\",\"authScheme\":\"Bearer:\"}",
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\",\"authScheme\":\"Bearer\\r\\n\"}",
            "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey + "\",\"authScheme\":\"" + "b".repeat(33) + "\"}"
        );

        for (String invalidJson : invalidPayloads) {
            assertThatThrownBy(() -> buildSsm(workerValues, new ArrayList<>(), new ArrayList<>(), req -> {
                if (req.name().equals(searchArn + ":1")) {
                    return parameterResponse(searchArn, 1L, ParameterType.SECURE_STRING, invalidJson);
                }
                return validParameterResponse(req);
            })).as("Payload should fail closed: %s", invalidJson)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageNotContaining(secretKey)
                .hasMessageNotContaining("pass@");
        }

        // Verify redacted toString() on internal DependencyCredentialPayload and HttpApiKeyParts records
        String validJson = "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + secretKey
            + "\",\"headerName\":\"x-api-key\",\"authScheme\":\"Bearer\"}";
        var payload = AwsDurableDeploymentConfigSourceFactory.parseDependencyCredentialPayload(validJson, "ai.search");
        var parts = AwsDurableDeploymentConfigSourceFactory.parseHttpApiKeyPayload(payload, "MANAGED");
        assertThat(payload.toString()).doesNotContain(secretKey).contains("REDACTED");
        assertThat(parts.toString()).doesNotContain(secretKey).contains("REDACTED");
    }

    @Test
    void httpApiKeyPreservesExpressionSyntaxAndBackslashesWithDefaultConfigInterceptors() {
        String searchArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_expr/web-search/app_api_client/v1";
        String bindingsJson = "[{\"bindingId\":\"search.default\",\"category\":\"ai.search\",\"credentialVersion\":1,\"endpointMode\":\"DIRECT\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"app_api_client\",\"slotName\":\"web-search\","
            + "\"ssmParameterArn\":\"" + searchArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}]";
        String digest = AwsDurableDeploymentConfigSourceFactory.sha256Digest(bindingsJson.getBytes(StandardCharsets.UTF_8));

        for (String expectedKey : List.of(
            "literal-${review.key.segment}-key",
            "literal-${missing.unreferenced.prop}-key",
            "prefix\\slash-${review.key.segment}-\\tail",
            "escaped\\${review.key.segment}-end",
            "plain\\backslash\\no-expr",
            "double$$dollar-no-expr"
        )) {
            String escapedForJson = expectedKey.replace("\\", "\\\\").replace("\"", "\\\"");
            String secretJson = "{\"baseUrl\":\"https://api.exa.ai\",\"apiKey\":\"" + escapedForJson + "\",\"headerName\":\"x-api-key\"}";
            var values = pinnedParameterWorkerValues();
            values.put("tpf.dependency.bindings.json", bindingsJson);
            values.put("tpf.dependency.bindings.digest", digest);
            values.put("review.key.segment", "MUST_NOT_EXPAND");

            var config = new SmallRyeConfigBuilder()
                .addDefaultInterceptors()
                .withMapping(PipelineOrchestratorConfig.class)
                .withSources(new PropertiesConfigSource(values, "deployment", 300))
                .withSources(new AwsDurableDeploymentConfigSourceFactory(
                    req -> { throw new AssertionError("Secrets Manager must not be read"); },
                    req -> {
                        if (req.name().equals(searchArn + ":1")) {
                            return parameterResponse(searchArn, 1L, ParameterType.SECURE_STRING, secretJson);
                        }
                        return validParameterResponse(req);
                    }))
                .build();

            assertThat(config.getValue("tpf.dependency.bindings.search.default.api-key", String.class))
                .as("binding api-key should round-trip verbatim for %s", expectedKey)
                .isEqualTo(expectedKey);
            assertThat(config.getValue("tpf.dependency.slots.web-search.app_api_client.api-key", String.class))
                .as("slot api-key should round-trip verbatim for %s", expectedKey)
                .isEqualTo(expectedKey);
        }
    }

    @Test
    void pinnedWorkerHydratesIamGrantDynamoDbWithoutReadingDependencySsmAndBeatsAppConfig() {
        String policyArn = "arn:aws:iam::123456789012:policy/tpf/deps/stack-a/env_prod/orders-db/persistence_runtime-0123456789ab";
        String tableArn = "arn:aws:dynamodb:us-east-2:123456789012:table/tpf-dep-stack-a-env_prod-orders-db";
        String indexArn = tableArn + "/index/*";
        String appConfigArn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/app-config/stack-a/env_prod/v1";

        String bindingsJson = "["
            + "{\"bindingId\":\"persistence.default\",\"bindingMode\":\"IAM_GRANT\",\"category\":\"dynamodb\","
            + "\"credentialVersion\":1,\"iamPolicyArn\":\"" + policyArn + "\","
            + "\"principalRole\":\"persistence_runtime\",\"region\":\"us-east-2\","
            + "\"resourceArns\":[\"" + tableArn + "\",\"" + indexArn + "\"],"
            + "\"slotName\":\"orders-db\",\"tableName\":\"tpf-dep-stack-a-env_prod-orders-db\","
            + "\"tablePrefix\":\"prod-\",\"tier\":\"MANAGED\"}"
            + "]";
        String digest = AwsDurableDeploymentConfigSourceFactory.sha256Digest(bindingsJson.getBytes(StandardCharsets.UTF_8));

        var values = pinnedParameterWorkerValues();
        values.put("tpf.aws.durable.app-config-parameter-arn", appConfigArn);
        values.put("tpf.aws.durable.app-config-parameter-version", "1");
        values.put("tpf.dependency.bindings.json", bindingsJson);
        values.put("tpf.dependency.bindings.digest", digest);

        var requests = new ArrayList<GetParameterRequest>();
        var config = buildSsm(values, new ArrayList<>(), requests, req -> {
            if (req.name().equals(appConfigArn + ":1")) {
                return parameterResponse(appConfigArn, 1L, ParameterType.STRING,
                    "{\"persistence.dynamodb.table\":\"spoofed-table\",\"quarkus.dynamodb.aws.region\":\"eu-west-1\"}");
            }
            return validParameterResponse(req);
        });

        // Strictly 2 SSM calls: worker signing key + app config. ZERO dependency SSM reads!
        assertThat(requests).containsExactly(
            GetParameterRequest.builder().name(values.get("tpf.aws.durable.worker-parameter-arn") + ":7").withDecryption(true).build(),
            GetParameterRequest.builder().name(appConfigArn + ":1").withDecryption(false).build());

        assertThat(config.getValue("persistence.dynamodb.table", String.class))
            .isEqualTo("tpf-dep-stack-a-env_prod-orders-db");
        assertThat(config.getValue("persistence.dynamodb.table-prefix", String.class))
            .isEqualTo("prod-");
        assertThat(config.getValue("quarkus.dynamodb.aws.region", String.class))
            .isEqualTo("us-east-2");
        assertThat(config.getValue("tpf.dependency.bindings.persistence.default.binding-mode", String.class))
            .isEqualTo("IAM_GRANT");
        assertThat(config.getValue("tpf.dependency.bindings.persistence.default.slot", String.class))
            .isEqualTo("orders-db");
        assertThat(config.getValue("tpf.dependency.bindings.persistence.default.category", String.class))
            .isEqualTo("dynamodb");
        assertThat(config.getValue("tpf.dependency.bindings.persistence.default.tier", String.class))
            .isEqualTo("MANAGED");
        assertThat(config.getValue("tpf.dependency.bindings.persistence.default.role", String.class))
            .isEqualTo("persistence_runtime");
        assertThat(config.getValue("tpf.dependency.bindings.persistence.default.credential-version", String.class))
            .isEqualTo("1");
        assertThat(config.getValue("tpf.dependency.bindings.persistence.default.region", String.class))
            .isEqualTo("us-east-2");
        assertThat(config.getValue("tpf.dependency.bindings.persistence.default.iam-policy-arn", String.class))
            .isEqualTo(policyArn);
        assertThat(config.getValue("tpf.dependency.bindings.persistence.default.resource-arns", String.class))
            .isEqualTo(tableArn + "," + indexArn);
        assertThat(config.getValue("tpf.dependency.bindings.persistence.default.table", String.class))
            .isEqualTo("tpf-dep-stack-a-env_prod-orders-db");
        assertThat(config.getValue("tpf.dependency.bindings.persistence.default.table-prefix", String.class))
            .isEqualTo("prod-");
        assertThat(config.getValue("tpf.dependency.slots.orders-db.persistence_runtime.table", String.class))
            .isEqualTo("tpf-dep-stack-a-env_prod-orders-db");
        assertThat(config.getValue("tpf.dependency.slots.orders-db.persistence_runtime.binding-mode", String.class))
            .isEqualTo("IAM_GRANT");
    }

    @Test
    void pinnedWorkerHandlesSharedAndDistinctDynamoDbTablesAndMixedSsmWithIamGrant() {
        String rwPolicy = "arn:aws:iam::123456789012:policy/tpf/deps/stack-a/env_prod/orders-db/persistence_runtime";
        String roPolicy = "arn:aws:iam::123456789012:policy/tpf/deps/stack-a/env_prod/orders-db/app_query_ro-abcdef012345";
        String tableA = "arn:aws:dynamodb:us-east-2:123456789012:table/orders-shared";
        String tableB = "arn:aws:dynamodb:us-east-2:123456789012:table/audit-separate";
        String roPolicyB = "arn:aws:iam::123456789012:policy/tpf/deps/stack-a/env_prod/audit-db/app_query_ro";

        // 1. Two roles sharing one table without persistence.default -> hydrates table, prefix, and region
        String sharedTableJson = "["
            + iamGrantEntry("orders.writer", "orders-db", "dynamodb", "persistence_runtime", rwPolicy, "us-east-2",
                List.of(tableA), "orders-shared", "p-")
            + ","
            + iamGrantEntry("orders.reader", "orders-db", "dynamodb", "app_query_ro", roPolicy, "us-east-2",
                List.of(tableA, tableA + "/index/*"), "orders-shared", "p-")
            + "]";
        var sharedValues = pinnedParameterWorkerValues();
        sharedValues.put("tpf.dependency.bindings.json", sharedTableJson);
        sharedValues.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(sharedTableJson.getBytes(StandardCharsets.UTF_8)));
        var sharedRequests = new ArrayList<GetParameterRequest>();
        var sharedCfg = buildSsm(sharedValues, new ArrayList<>(), sharedRequests, this::validParameterResponse);
        assertThat(sharedRequests).hasSize(1);
        assertThat(sharedCfg.getValue("persistence.dynamodb.table", String.class)).isEqualTo("orders-shared");
        assertThat(sharedCfg.getValue("persistence.dynamodb.table-prefix", String.class)).isEqualTo("p-");
        assertThat(sharedCfg.getValue("quarkus.dynamodb.aws.region", String.class)).isEqualTo("us-east-2");
        assertThat(sharedCfg.getValue("tpf.dependency.slots.orders-db.persistence_runtime.table", String.class))
            .isEqualTo("orders-shared");
        assertThat(sharedCfg.getValue("tpf.dependency.slots.orders-db.app_query_ro.table", String.class))
            .isEqualTo("orders-shared");

        // 2. Two roles sharing one table with inconsistent prefixes -> hydrates table & region, omits table-prefix
        String inconsistentPrefixJson = "["
            + iamGrantEntry("orders.writer", "orders-db", "dynamodb", "persistence_runtime", rwPolicy, "us-east-2",
                List.of(tableA), "orders-shared", "p-")
            + ","
            + iamGrantEntry("orders.reader", "orders-db", "dynamodb", "app_query_ro", roPolicy, "us-east-2",
                List.of(tableA), "orders-shared", null)
            + "]";
        var inconsistentValues = pinnedParameterWorkerValues();
        inconsistentValues.put("tpf.dependency.bindings.json", inconsistentPrefixJson);
        inconsistentValues.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(inconsistentPrefixJson.getBytes(StandardCharsets.UTF_8)));
        var inconsistentCfg = buildSsm(inconsistentValues, new ArrayList<>(), new ArrayList<>(), this::validParameterResponse);
        assertThat(inconsistentCfg.getValue("persistence.dynamodb.table", String.class)).isEqualTo("orders-shared");
        assertThat(inconsistentCfg.getOptionalValue("persistence.dynamodb.table-prefix", String.class)).isEmpty();
        assertThat(inconsistentCfg.getValue("quarkus.dynamodb.aws.region", String.class)).isEqualTo("us-east-2");

        // 3. Multiple different tables without persistence.default -> leaves persistence.dynamodb.table unset, keeps region when shared
        String distinctTablesJson = "["
            + iamGrantEntry("orders.writer", "orders-db", "dynamodb", "persistence_runtime", rwPolicy, "us-east-2",
                List.of(tableA), "orders-shared", null)
            + ","
            + iamGrantEntry("audit.reader", "audit-db", "dynamodb", "app_query_ro", roPolicyB, "us-east-2",
                List.of(tableB), "audit-separate", null)
            + "]";
        var distinctValues = pinnedParameterWorkerValues();
        distinctValues.put("tpf.dependency.bindings.json", distinctTablesJson);
        distinctValues.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(distinctTablesJson.getBytes(StandardCharsets.UTF_8)));
        var distinctCfg = buildSsm(distinctValues, new ArrayList<>(), new ArrayList<>(), this::validParameterResponse);
        assertThat(distinctCfg.getOptionalValue("persistence.dynamodb.table", String.class)).isEmpty();
        assertThat(distinctCfg.getValue("quarkus.dynamodb.aws.region", String.class)).isEqualTo("us-east-2");
        assertThat(distinctCfg.getValue("tpf.dependency.bindings.orders.writer.table", String.class)).isEqualTo("orders-shared");
        assertThat(distinctCfg.getValue("tpf.dependency.bindings.audit.reader.table", String.class)).isEqualTo("audit-separate");

        // 4. Different regions without persistence.default -> omits quarkus.dynamodb.aws.region
        String westTable = "arn:aws:dynamodb:us-west-2:123456789012:table/audit-separate";
        String distinctRegionJson = "["
            + iamGrantEntry("orders.writer", "orders-db", "dynamodb", "persistence_runtime", rwPolicy, "us-east-2",
                List.of(tableA), "orders-shared", null)
            + ","
            + iamGrantEntry("audit.reader", "audit-db", "dynamodb", "app_query_ro", roPolicyB, "us-west-2",
                List.of(westTable), "audit-separate", null)
            + "]";
        var distinctRegionValues = pinnedParameterWorkerValues();
        distinctRegionValues.put("tpf.dependency.bindings.json", distinctRegionJson);
        distinctRegionValues.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(distinctRegionJson.getBytes(StandardCharsets.UTF_8)));
        var distinctRegionCfg = buildSsm(distinctRegionValues, new ArrayList<>(), new ArrayList<>(), this::validParameterResponse);
        assertThat(distinctRegionCfg.getOptionalValue("persistence.dynamodb.table", String.class)).isEmpty();
        assertThat(distinctRegionCfg.getOptionalValue("quarkus.dynamodb.aws.region", String.class)).isEmpty();

        // 5. Mixed SSM_SECRET_REF (explicit bindingMode) + IAM_GRANT: only SSM binding hits ssm:GetParameter!
        String cacheArn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/stack-a/env_prod/app-cache/app_cache_rw/v1";
        String mixedJson = "["
            + "{\"bindingId\":\"cache.default\",\"bindingMode\":\"SSM_SECRET_REF\",\"category\":\"cache.redis\","
            + "\"credentialVersion\":1,\"endpointMode\":\"POOLED\",\"maxPoolSizePerWorker\":2,"
            + "\"principalRole\":\"app_cache_rw\",\"slotName\":\"app-cache\","
            + "\"ssmParameterArn\":\"" + cacheArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"},"
            + iamGrantEntry("persistence.default", "orders-db", "dynamodb", "persistence_runtime", rwPolicy, "us-east-2",
                List.of(tableA), "orders-shared", null)
            + "]";
        var mixedValues = pinnedParameterWorkerValues();
        mixedValues.put("tpf.dependency.bindings.json", mixedJson);
        mixedValues.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(mixedJson.getBytes(StandardCharsets.UTF_8)));
        var mixedRequests = new ArrayList<GetParameterRequest>();
        var mixedCfg = buildSsm(mixedValues, new ArrayList<>(), mixedRequests, req -> {
            if (req.name().equals(cacheArn + ":1")) {
                return parameterResponse(cacheArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"rediss://u:secret-cache-tok@cache.example.com:6379/0\"}");
            }
            return validParameterResponse(req);
        });
        assertThat(mixedRequests).containsExactly(
            GetParameterRequest.builder().name(mixedValues.get("tpf.aws.durable.worker-parameter-arn") + ":7").withDecryption(true).build(),
            GetParameterRequest.builder().name(cacheArn + ":1").withDecryption(true).build());
        assertThat(mixedCfg.getValue("quarkus.redis.hosts", String.class))
            .isEqualTo("rediss://u:secret-cache-tok@cache.example.com:6379/0");
        assertThat(mixedCfg.getValue("persistence.dynamodb.table", String.class)).isEqualTo("orders-shared");
        assertThat(mixedCfg.getValue("quarkus.dynamodb.aws.region", String.class)).isEqualTo("us-east-2");
    }

    @Test
    void iamGrantDependencyBindingsFailClosedOnSecurityAndValidationViolations() {
        String validPolicy = "arn:aws:iam::123456789012:policy/tpf/deps/stack-a/env_prod/orders-db/persistence_runtime";
        String validTableArn = "arn:aws:dynamodb:us-east-2:123456789012:table/orders-table";
        String validSsmArn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/stack-a/env_prod/orders-db/persistence_runtime/v1";

        // 11 distinct IAM managed policies (> AWS quota guard of 10), kept under 4096-byte JSON limit
        var eleven = new StringBuilder("[");
        for (int i = 0; i < 11; i++) {
            if (i > 0) eleven.append(',');
            String s = "s" + i;
            eleven.append(iamGrantEntry(
                "b" + i, s, "dynamodb", "rw",
                "arn:aws:iam::123456789012:policy/tpf/deps/a/e/" + s + "/rw",
                "us-east-2",
                List.of("arn:aws:dynamodb:us-east-2:123456789012:table/tb" + i),
                "tb" + i, null));
        }
        eleven.append(']');
        assertThat(eleven.toString().getBytes(StandardCharsets.UTF_8).length).isLessThanOrEqualTo(4096);

        // 9 resource ARNs (> max 8)
        var nineArns = List.of(
            validTableArn + "/index/i1", validTableArn + "/index/i2", validTableArn + "/index/i3",
            validTableArn + "/index/i4", validTableArn + "/index/i5", validTableArn + "/index/i6",
            validTableArn + "/index/i7", validTableArn + "/index/i8", validTableArn + "/index/i9");

        List<String> invalidPayloads = List.of(
            // Unknown bindingMode
            "[" + singleBindingEntry("bad.mode", validSsmArn, 1, 2).replace("\"bindingId\"", "\"bindingMode\":\"UNKNOWN\",\"bindingId\"") + "]",
            // SSM_SECRET_REF smuggling iamPolicyArn
            "[" + singleBindingEntry("ssm.iam", validSsmArn, 1, 2).replace("}", ",\"iamPolicyArn\":\"" + validPolicy + "\"}") + "]",
            // IAM_GRANT smuggling ssmParameterArn / ssmParameterVersion
            "[" + iamGrantEntry("iam.ssm", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn), "orders-table", null)
                .replace("}", ",\"ssmParameterArn\":\"" + validSsmArn + "\"}") + "]",
            "[" + iamGrantEntry("iam.ssmver", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn), "orders-table", null)
                .replace("}", ",\"ssmParameterVersion\":\"1\"}") + "]",
            // Cross-slot policy ARN
            "[" + iamGrantEntry("cross.slot", "orders-db", "dynamodb", "persistence_runtime",
                "arn:aws:iam::123456789012:policy/tpf/deps/stack-a/env_prod/other-db/persistence_runtime",
                "us-east-2", List.of(validTableArn), "orders-table", null) + "]",
            // Cross-role policy ARN
            "[" + iamGrantEntry("cross.role", "orders-db", "dynamodb", "persistence_runtime",
                "arn:aws:iam::123456789012:policy/tpf/deps/stack-a/env_prod/orders-db/app_query_ro",
                "us-east-2", List.of(validTableArn), "orders-table", null) + "]",
            // Invalid policy ARN prefix / path traversal / bad hash suffix
            "[" + iamGrantEntry("bad.prefix", "orders-db", "dynamodb", "persistence_runtime",
                "arn:aws:iam::123456789012:policy/tpf/other/stack-a/env_prod/orders-db/persistence_runtime",
                "us-east-2", List.of(validTableArn), "orders-table", null) + "]",
            "[" + iamGrantEntry("bad.trav", "orders-db", "dynamodb", "persistence_runtime",
                "arn:aws:iam::123456789012:policy/tpf/deps/stack-a/env..prod/orders-db/persistence_runtime",
                "us-east-2", List.of(validTableArn), "orders-table", null) + "]",
            "[" + iamGrantEntry("bad.hash", "orders-db", "dynamodb", "persistence_runtime",
                validPolicy + "-ABCDEF012345",
                "us-east-2", List.of(validTableArn), "orders-table", null) + "]",
            // Missing tableName for dynamodb
            "[" + iamGrantEntry("no.table", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn), null, null) + "]",
            // Invalid region
            "[" + iamGrantEntry("bad.region", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us_east_2",
                List.of(validTableArn), "orders-table", null) + "]",
            // Empty, >8, wildcard-only, traversal, and control-char resourceArns
            "[" + iamGrantEntry("empty.arns", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(), "orders-table", null) + "]",
            "[" + iamGrantEntry("nine.arns", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                nineArns, "orders-table", null) + "]",
            "[" + iamGrantEntry("wild.arn", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of("arn:aws:dynamodb:us-east-2:123456789012:*"), "orders-table", null) + "]",
            "[" + iamGrantEntry("trav.arn", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of("arn:aws:dynamodb:us-east-2:123456789012:table/foo/../bar"), "orders-table", null) + "]",
            "[" + iamGrantEntry("ctrl.arn", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn + "\\n"), "orders-table", null) + "]",
            // Credential/secret patterns inside IAM_GRANT JSON
            "[" + iamGrantEntry("leak.uri", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn), "orders-table", null)
                .replace("}", ",\"note\":\"postgresql://u:secret123@db.example/app\"}") + "]",
            "[" + iamGrantEntry("leak.akia", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn), "orders-table", null)
                .replace("}", ",\"note\":\"AKIAIOSFODNN7EXAMPLE\"}") + "]",
            "[" + iamGrantEntry("leak.pem", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn), "orders-table", null)
                .replace("}", ",\"note\":\"-----BEGIN PRIVATE KEY-----\"}") + "]",
            "[" + iamGrantEntry("leak.pw", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn), "orders-table", null)
                .replace("}", ",\"note\":\"password=supersecret\"}") + "]",
            "[" + iamGrantEntry("leak.bearer", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn), "orders-table", null)
                .replace("}", ",\"note\":\"Bearer eyJhbGciOiJIUzI1NiJ9\"}") + "]",
            "[" + iamGrantEntry("leak.napi", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn), "orders-table", null)
                .replace("}", ",\"note\":\"napi_secret_value\"}") + "]",
            "[" + iamGrantEntry("leak.tpf", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn), "orders-table", null)
                .replace("}", ",\"note\":\"tpf_tok_secret_value\"}") + "]",
            "[" + iamGrantEntry("leak.stripe", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn), "orders-table", null)
                .replace("}", ",\"note\":\"sk_live_secret_value\"}") + "]",
            "[" + iamGrantEntry("leak.field", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn), "orders-table", null)
                .replace("}", ",\"password\":\"plain\"}") + "]",
            // >10 distinct managed policies (verified explicitly below)
            "[" + iamGrantEntry("bad.table", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
                List.of(validTableArn), "ab", null) + "]"
        );

        for (String badJson : invalidPayloads) {
            var values = pinnedParameterWorkerValues();
            values.put("tpf.dependency.bindings.json", badJson);
            values.put("tpf.dependency.bindings.digest",
                AwsDurableDeploymentConfigSourceFactory.sha256Digest(badJson.getBytes(StandardCharsets.UTF_8)));
            assertNoProviderRead(values);
        }

        // Verify the exact 10-policy quota guard message (not the 4096-byte cap)
        var elevenValues = pinnedParameterWorkerValues();
        elevenValues.put("tpf.dependency.bindings.json", eleven.toString());
        elevenValues.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(eleven.toString().getBytes(StandardCharsets.UTF_8)));
        var elevenSecrets = new ArrayList<GetSecretValueRequest>();
        var elevenParams = new ArrayList<GetParameterRequest>();
        assertThatThrownBy(() -> buildSsm(elevenValues, elevenSecrets, elevenParams, this::validParameterResponse))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("10 distinct IAM managed policies");
        assertThat(elevenSecrets).isEmpty();
        assertThat(elevenParams).isEmpty();

        // Also assert credential leak errors never echo the offending secret value
        String secretLeakJson = "[" + iamGrantEntry("leak.echo", "orders-db", "dynamodb", "persistence_runtime", validPolicy, "us-east-2",
            List.of(validTableArn), "orders-table", null)
            .replace("}", ",\"note\":\"sk_live_never_echo_999\"}") + "]";
        var leakValues = pinnedParameterWorkerValues();
        leakValues.put("tpf.dependency.bindings.json", secretLeakJson);
        leakValues.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(secretLeakJson.getBytes(StandardCharsets.UTF_8)));
        assertThatThrownBy(() -> buildSsm(leakValues, new ArrayList<>(), new ArrayList<>(), this::validParameterResponse))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageNotContaining("sk_live_never_echo_999");

        // Tampered digest on IAM_GRANT fails before any SSM call
        String goodJson = "[" + iamGrantEntry("persistence.default", "orders-db", "dynamodb", "persistence_runtime",
            validPolicy, "us-east-2", List.of(validTableArn), "orders-table", null) + "]";
        var tampered = pinnedParameterWorkerValues();
        tampered.put("tpf.dependency.bindings.json", goodJson);
        tampered.put("tpf.dependency.bindings.digest", "sha256:" + "f".repeat(64));
        assertNoProviderRead(tampered);

        // Non-secret tableName containing word "secret" without '=' or ':' must still succeed
        String harmlessJson = "[" + iamGrantEntry("persistence.default", "orders-db", "dynamodb", "persistence_runtime",
            validPolicy, "us-east-2", List.of(validTableArn), "my-secret-notes", null) + "]";
        var harmless = pinnedParameterWorkerValues();
        harmless.put("tpf.dependency.bindings.json", harmlessJson);
        harmless.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(harmlessJson.getBytes(StandardCharsets.UTF_8)));
        assertThat(buildSsm(harmless, new ArrayList<>(), new ArrayList<>(), this::validParameterResponse)
            .getValue("persistence.dynamodb.table", String.class)).isEqualTo("my-secret-notes");
    }

    private static String iamGrantEntry(
        String bindingId, String slotName, String category, String principalRole, String iamPolicyArn,
        String region, List<String> resourceArns, String tableName, String tablePrefix) {
        var arnsJson = new StringBuilder("[");
        for (int i = 0; i < resourceArns.size(); i++) {
            if (i > 0) arnsJson.append(',');
            arnsJson.append('"').append(resourceArns.get(i)).append('"');
        }
        arnsJson.append(']');
        var json = new StringBuilder("{")
            .append("\"bindingId\":\"").append(bindingId).append('"')
            .append(",\"bindingMode\":\"IAM_GRANT\"")
            .append(",\"category\":\"").append(category).append('"')
            .append(",\"credentialVersion\":1")
            .append(",\"iamPolicyArn\":\"").append(iamPolicyArn).append('"')
            .append(",\"principalRole\":\"").append(principalRole).append('"')
            .append(",\"region\":\"").append(region).append('"')
            .append(",\"resourceArns\":").append(arnsJson)
            .append(",\"slotName\":\"").append(slotName).append('"');
        if (tableName != null) {
            json.append(",\"tableName\":\"").append(tableName).append('"');
        }
        if (tablePrefix != null) {
            json.append(",\"tablePrefix\":\"").append(tablePrefix).append('"');
        }
        json.append(",\"tier\":\"MANAGED\"}");
        return json.toString();
    }

    @Test
    void readOnlyHostBootsWithZeroAwsCallsWhenNoBindingsOrAppParametersAreConfigured() {
        var values = new HashMap<String, String>();
        values.put("pipeline.host.read-only", "true");
        values.put("tpf.aws.durable.pinned-rest-worker", "false");
        values.put("pipeline.orchestrator.worker.rest.server-enabled", "false");
        values.put("pipeline.orchestrator.mode", "QUEUE_ASYNC");

        var secrets = new ArrayList<GetSecretValueRequest>();
        var parameters = new ArrayList<GetParameterRequest>();
        var config = buildSsm(values, secrets, parameters, this::validParameterResponse);

        assertThat(secrets).isEmpty();
        assertThat(parameters).isEmpty();
        var runtime = config.getConfigMapping(PipelineOrchestratorConfig.class);
        assertThat(runtime.processLoopsDisabled()).isTrue();
        assertThat(runtime.workerRest().serverEnabled()).isFalse();
        assertThat(config.getValue("quarkus.http.host", String.class)).isEqualTo("0.0.0.0");
        assertThat(config.getOptionalValue("tpf.aws.durable.worker-signing-key", String.class)).isEmpty();
    }

    @Test
    void readOnlyHostResolvesReadOnlyPostgresBindingAndAppParametersWithoutWorkerSigningKey() {
        String roDbArn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/stack-a/env-a/query-db/app_query_ro/v1";
        String appConfigArn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/app-config/example/env-a/v1";
        String appSecretsArn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/app-secrets/example/env-a/v1";

        String bindingsJson = "[{\"bindingId\":\"read.model\",\"category\":\"postgres\",\"credentialVersion\":1,"
            + "\"endpointMode\":\"POOLED\",\"maxPoolSizePerWorker\":4,\"principalRole\":\"app_query_ro\","
            + "\"slotName\":\"query-db\",\"ssmParameterArn\":\"" + roDbArn + "\","
            + "\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}]";
        String digest = AwsDurableDeploymentConfigSourceFactory.sha256Digest(
            bindingsJson.getBytes(StandardCharsets.UTF_8));

        var values = new HashMap<String, String>();
        values.put("pipeline.host.read-only", "true");
        values.put("tpf.aws.durable.pinned-rest-worker", "false");
        values.put("pipeline.orchestrator.worker.rest.server-enabled", "false");
        values.put("tpf.dependency.bindings.json", bindingsJson);
        values.put("tpf.dependency.bindings.digest", digest);
        values.put("tpf.aws.durable.app-config-parameter-arn", appConfigArn);
        values.put("tpf.aws.durable.app-config-parameter-version", "1");
        values.put("tpf.aws.durable.app-secrets-parameter-arn", appSecretsArn);
        values.put("tpf.aws.durable.app-secrets-parameter-version", "1");

        var secrets = new ArrayList<GetSecretValueRequest>();
        var parameters = new ArrayList<GetParameterRequest>();
        var config = buildSsm(values, secrets, parameters, req -> {
            if (req.name().equals(roDbArn + ":1")) {
                return parameterResponse(roDbArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://ro_user:ro_secret_pw@db.example.internal:5432/appdb?sslmode=require\","
                        + "\"endpointMode\":\"POOLED\",\"maxPoolSize\":4}");
            }
            if (req.name().equals(appConfigArn + ":1")) {
                return parameterResponse(appConfigArn, 1L, ParameterType.STRING,
                    "{\"app.query.page-size\":\"50\"}");
            }
            if (req.name().equals(appSecretsArn + ":1")) {
                return parameterResponse(appSecretsArn, 1L, ParameterType.SECURE_STRING,
                    "{\"APP_READ_KEY\":\"ro-key-123\"}");
            }
            throw new AssertionError("Unexpected parameter read: " + req.name());
        });

        assertThat(secrets).isEmpty();
        assertThat(parameters).containsExactly(
            GetParameterRequest.builder().name(roDbArn + ":1").withDecryption(true).build(),
            GetParameterRequest.builder().name(appConfigArn + ":1").withDecryption(false).build(),
            GetParameterRequest.builder().name(appSecretsArn + ":1").withDecryption(true).build());
        assertThat(config.getOptionalValue("tpf.aws.durable.worker-signing-key", String.class)).isEmpty();
        assertThat(config.getValue("quarkus.datasource.db-kind", String.class)).isEqualTo("postgresql");
        assertThat(config.getValue("quarkus.datasource.reactive.url", String.class))
            .isEqualTo("postgresql://db.example.internal:5432/appdb?sslmode=require");
        assertThat(config.getValue("quarkus.datasource.jdbc.url", String.class))
            .isEqualTo("jdbc:postgresql://db.example.internal:5432/appdb?sslmode=require");
        assertThat(config.getValue("quarkus.datasource.username", String.class)).isEqualTo("ro_user");
        assertThat(config.getValue("quarkus.datasource.password", String.class)).isEqualTo("ro_secret_pw");
        assertThat(config.getValue("quarkus.datasource.reactive.max-size", Integer.class)).isEqualTo(4);
        assertThat(config.getValue("app.query.page-size", String.class)).isEqualTo("50");
        assertThat(config.getValue("APP_READ_KEY", String.class)).isEqualTo("ro-key-123");
        assertThat(config.getValue("quarkus.http.host", String.class)).isEqualTo("0.0.0.0");

        // Enforce digest mismatch fail-closed before any AWS call.
        var badDigest = new HashMap<>(values);
        badDigest.put("tpf.dependency.bindings.digest", "sha256:" + "0".repeat(64));
        assertNoProviderRead(badDigest);

        // Enforce ARN collision between app-config and app-secrets before any AWS call.
        var collidingArns = new HashMap<>(values);
        collidingArns.put("tpf.aws.durable.app-secrets-parameter-arn", appConfigArn);
        assertNoProviderRead(collidingArns);

        // Enforce ARN collision between dependency binding and app-secrets before any AWS call.
        var depCollision = new HashMap<>(values);
        depCollision.put("tpf.aws.durable.app-secrets-parameter-arn", roDbArn);
        assertNoProviderRead(depCollision);
    }

    @Test
    void readOnlyHostPrefersQueryDefaultWhenMultiplePostgresBindingsExistAndSkipsAmbiguousDefault() {
        String primaryArn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/stack-a/env-a/query-db/app_query_ro/v1";
        String secondaryArn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/stack-a/env-a/analytics-db/app_query_ro/v1";

        String withQueryDefault = "["
            + "{\"bindingId\":\"query.default\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":3,\"principalRole\":\"app_query_ro\",\"slotName\":\"query-db\","
            + "\"ssmParameterArn\":\"" + primaryArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"},"
            + "{\"bindingId\":\"analytics.ro\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"app_query_ro\",\"slotName\":\"analytics-db\","
            + "\"ssmParameterArn\":\"" + secondaryArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}"
            + "]";
        var values = new HashMap<String, String>();
        values.put("pipeline.host.read-only", "true");
        values.put("tpf.dependency.bindings.json", withQueryDefault);
        values.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(withQueryDefault.getBytes(StandardCharsets.UTF_8)));

        var config = buildSsm(values, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(primaryArn + ":1")) {
                return parameterResponse(primaryArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://q_user:q_pass@query.example.internal:5432/querydb\"}");
            }
            if (req.name().equals(secondaryArn + ":1")) {
                return parameterResponse(secondaryArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://a_user:a_pass@analytics.example.internal:5432/analyticsdb\"}");
            }
            throw new AssertionError("Unexpected parameter read: " + req.name());
        });
        assertThat(config.getValue("quarkus.datasource.reactive.url", String.class))
            .isEqualTo("postgresql://query.example.internal:5432/querydb");

        String ambiguousBindings = "["
            + "{\"bindingId\":\"first.ro\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":3,\"principalRole\":\"app_query_ro\",\"slotName\":\"query-db\","
            + "\"ssmParameterArn\":\"" + primaryArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"},"
            + "{\"bindingId\":\"second.ro\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"app_query_ro\",\"slotName\":\"analytics-db\","
            + "\"ssmParameterArn\":\"" + secondaryArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}"
            + "]";
        values.put("tpf.dependency.bindings.json", ambiguousBindings);
        values.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(ambiguousBindings.getBytes(StandardCharsets.UTF_8)));
        var ambiguousConfig = buildSsm(values, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(primaryArn + ":1")) {
                return parameterResponse(primaryArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://q_user:q_pass@query.example.internal:5432/querydb\"}");
            }
            if (req.name().equals(secondaryArn + ":1")) {
                return parameterResponse(secondaryArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://a_user:a_pass@analytics.example.internal:5432/analyticsdb\"}");
            }
            throw new AssertionError("Unexpected parameter read: " + req.name());
        });
        assertThat(ambiguousConfig.getOptionalValue("quarkus.datasource.reactive.url", String.class)).isEmpty();
        assertThat(ambiguousConfig.getValue("tpf.dependency.bindings.first.ro.reactive-url", String.class))
            .isEqualTo("postgresql://query.example.internal:5432/querydb");
        assertThat(ambiguousConfig.getValue("tpf.dependency.bindings.second.ro.reactive-url", String.class))
            .isEqualTo("postgresql://analytics.example.internal:5432/analyticsdb");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "tpf.aws.durable.pinned-rest-worker, true",
        "tpf.aws.durable.pinned-rest-worker, invalid",
        "tpf.aws.durable.rest-lifecycle-only, true",
        "tpf.aws.durable.transition-worker-only, true",
        "tpf.aws.durable.http.enabled, true",
        "pipeline.orchestrator.worker.rest.server-enabled, true",
        "tpf.aws.durable.deployment-validation, validated",
        "tpf.aws.durable.configuration, {}",
        "tpf.aws.durable.shared-rest-coordination, true",
        "tpf.aws.durable.transition-worker-placement, FUNCTION",
        "tpf.aws.durable.http.coordinator-function-family, arn:aws:lambda:us-east-1:123456789012:function:coord",
        "tpf.aws.durable.command-effect-table, effects_tbl",
        "tpf.aws.durable.query-capture-table, captures_tbl",
        "tpf.aws.durable.signing-source, SSM_STANDARD",
        "tpf.aws.durable.resume-token-secret-arn, arn:aws:secretsmanager:us-east-1:123456789012:secret:r-123456",
        "tpf.aws.durable.resume-token-secret-version, 01234567890123456789012345678901",
        "tpf.aws.durable.resume-token-parameter-arn, arn:aws:ssm:us-east-1:123456789012:parameter/tpf/r",
        "tpf.aws.durable.resume-token-parameter-version, 1",
        "tpf.aws.durable.worker-secret-arn, arn:aws:secretsmanager:us-east-1:123456789012:secret:w-123456",
        "tpf.aws.durable.worker-secret-version, 01234567890123456789012345678901",
        "tpf.aws.durable.worker-parameter-arn, arn:aws:ssm:us-east-1:123456789012:parameter/tpf/w",
        "tpf.aws.durable.worker-parameter-version, 7",
        "pipeline.orchestrator.resume-token-secret, inline-secret",
        "pipeline.orchestrator.worker.sqs.shared-secret, inline-secret",
        "pipeline.orchestrator.worker.sqs.shared-secret-ref, env:SQS_SECRET",
        "pipeline.orchestrator.worker.rest.shared-secret, inline-secret",
        "pipeline.orchestrator.worker.rest.shared-secret-ref, env:REST_SECRET"
    })
    void readOnlyHostFailsClosedBeforeAnyAwsCallWhenCombinedWithDurableOrWorkerSettings(String key, String value) {
        var values = new HashMap<String, String>();
        values.put("pipeline.host.read-only", "true");
        values.put(key, value);
        assertNoProviderRead(values);
    }

    @Test
    void readOnlyHostFalsePreservesExistingPinnedWorkerBehavior() {
        var values = pinnedParameterWorkerValues();
        values.put("pipeline.host.read-only", "false");
        var parameters = new ArrayList<GetParameterRequest>();
        var config = buildSsm(values, new ArrayList<>(), parameters, this::validParameterResponse);
        assertThat(parameters).hasSize(1);
        assertThat(config.getValue("tpf.aws.durable.worker-signing-key", String.class)).isEqualTo(SECRET);
        assertThat(config.getValue("pipeline.host.read-only", String.class)).isEqualTo("false");
    }

    @Test
    void readOnlyHostCaseInsensitiveAndInvalidBooleansFailClosedBeforeAwsCalls() {
        var uppercaseConflict = pinnedParameterWorkerValues();
        uppercaseConflict.put("pipeline.host.read-only", "TRUE");
        assertNoProviderRead(uppercaseConflict);

        var uppercaseFlagConflict = new HashMap<String, String>();
        uppercaseFlagConflict.put("pipeline.host.read-only", "true");
        uppercaseFlagConflict.put("tpf.aws.durable.pinned-rest-worker", "TRUE");
        assertNoProviderRead(uppercaseFlagConflict);

        for (String badBoolean : List.of("invalid", "1", "yes")) {
            var badReadOnly = pinnedParameterWorkerValues();
            badReadOnly.put("pipeline.host.read-only", badBoolean);
            assertNoProviderRead(badReadOnly);

            var badWorkerFlag = new HashMap<String, String>();
            badWorkerFlag.put("pipeline.host.read-only", "true");
            badWorkerFlag.put("tpf.aws.durable.pinned-rest-worker", badBoolean);
            assertNoProviderRead(badWorkerFlag);
        }

        var uppercaseReadOnly = new HashMap<String, String>();
        uppercaseReadOnly.put("pipeline.host.read-only", "TRUE");
        uppercaseReadOnly.put("tpf.aws.durable.pinned-rest-worker", "FALSE");
        uppercaseReadOnly.put("tpf.aws.durable.rest-lifecycle-only", "   ");
        var parameters = new ArrayList<GetParameterRequest>();
        var config = buildSsm(uppercaseReadOnly, new ArrayList<>(), parameters, this::validParameterResponse);
        assertThat(parameters).isEmpty();
        assertThat(config.getValue("pipeline.host.read-only", String.class)).isEqualTo("true");
        assertThat(config.getValue("pipeline.orchestrator.process-loops-disabled", String.class)).isEqualTo("true");
    }

    @Test
    void appParameterBundlesRejectPipelineHostKeysAndPinnedWorkerPinsReadOnlyFalse() {
        for (String reserved : List.of("pipeline.host.read-only", "PIPELINE_HOST_READ_ONLY", "pipeline.host.custom")) {
            assertThat(AwsDurableDeploymentConfigSourceFactory.isReservedAppKey(reserved)).isTrue();
            assertThatThrownBy(() -> AwsDurableDeploymentConfigSourceFactory.parseAppParameterBundle(
                "{\"" + reserved + "\":\"true\"}", "app-config"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("invalid or reserved key");
            assertThatThrownBy(() -> AwsDurableDeploymentConfigSourceFactory.parseAppParameterBundle(
                "{\"" + reserved + "\":\"true\"}", "app-secrets"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("invalid or reserved key");
        }

        // Pinned worker explicitly pins pipeline.host.read-only=false at ordinal 500.
        var values = pinnedParameterWorkerValues();
        var parameters = new ArrayList<GetParameterRequest>();
        var config = buildSsm(values, new ArrayList<>(), parameters, this::validParameterResponse);
        assertThat(parameters).hasSize(1);
        assertThat(config.getValue("pipeline.host.read-only", String.class)).isEqualTo("false");
        assertThat(config.getConfigValue("pipeline.host.read-only").getConfigSourceOrdinal()).isEqualTo(500);
    }

    @Test
    void deploymentFactoryDelegatesQuerySigningWithoutDuplicateSsmCallsAndRejectsOutsideReadOnly() {
        String querySigningArn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/query-signing/example/v1";
        var values = new HashMap<String, String>();
        values.put("pipeline.host.read-only", "true");
        values.put("tpf.aws.query-signing.parameter-arn", querySigningArn);
        values.put("tpf.aws.query-signing.parameter-version", "4");

        // Direct test delegation (spiManaged=false) resolves once
        var delegatedCalls = new ArrayList<GetParameterRequest>();
        var delegatedConfig = buildSsm(values, new ArrayList<>(), delegatedCalls, req -> {
            assertThat(req.name()).isEqualTo(querySigningArn + ":4");
            return parameterResponse(querySigningArn, 4L, ParameterType.SECURE_STRING, SECRET);
        });
        assertThat(delegatedCalls).hasSize(1);
        assertThat(delegatedConfig.getValue("tpf.aws.read-query.signing-key", String.class)).isEqualTo(SECRET);
        assertThat(delegatedConfig.getValue("pipeline.host.read-query.guard-enabled", String.class)).isEqualTo("true");

        // Coexistence with both SPI factories on classpath performs exactly ONE SSM read (no duplicate)
        var combinedCalls = new ArrayList<GetParameterRequest>();
        var combinedConfig = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withSources(new PropertiesConfigSource(values, "deployment", 300))
            .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                req -> { throw new AssertionError("Secrets Manager must not be read"); },
                req -> {
                    combinedCalls.add(req);
                    return parameterResponse(querySigningArn, 4L, ParameterType.SECURE_STRING, SECRET);
                }))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("Secrets Manager must not be read"); },
                req -> {
                    combinedCalls.add(req);
                    throw new AssertionError("spiManaged deployment factory must not duplicate SSM read");
                },
                true))
            .build();
        assertThat(combinedCalls).hasSize(1);
        assertThat(combinedConfig.getValue("tpf.aws.read-query.signing-key", String.class)).isEqualTo(SECRET);
        assertThat(combinedConfig.getValue("pipeline.host.read-query.guard-enabled", String.class)).isEqualTo("true");

        // Reject query-signing SSM parameters in coordinator, shared-rest, and unvalidated modes before any AWS call
        var coordinator = validConfiguration();
        coordinator.put("tpf.aws.query-signing.parameter-arn", querySigningArn);
        coordinator.put("tpf.aws.query-signing.parameter-version", "4");
        assertNoProviderRead(coordinator);

        var sharedRest = validConfiguration();
        sharedRest.put("tpf.aws.durable.shared-rest-coordination", "true");
        sharedRest.put("tpf.aws.durable.rest-signing-region", "us-east-1");
        sharedRest.put("pipeline.orchestrator.control-plane.enabled", "true");
        sharedRest.put("pipeline.orchestrator.control-plane.require-remote-worker", "true");
        sharedRest.put("pipeline.orchestrator.control-plane.payload-materialization", "SERIALIZED");
        sharedRest.put("pipeline.orchestrator.worker.targeting-mode", "registered-rest");
        sharedRest.put("tpf.aws.query-signing.parameter-arn", querySigningArn);
        sharedRest.put("tpf.aws.query-signing.parameter-version", "4");
        assertNoProviderRead(sharedRest);

        var unvalidated = new HashMap<String, String>();
        unvalidated.put("tpf.aws.query-signing.parameter-arn", querySigningArn);
        unvalidated.put("tpf.aws.query-signing.parameter-version", "4");
        assertNoProviderRead(unvalidated);
    }

    @Test
    void pinnedWorkerHydratesDefaultDatasourceForSoleWritablePostgresBindingRegardlessOfBindingId() {
        String appRwArn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/stack-a/env-a/orders-db/app_rw/v1";
        String auditRwArn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/stack-a/env-a/audit-db/persistence_runtime/v1";
        String roArn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/stack-a/env-a/analytics-db/app_query_ro/v1";

        // 1. Sole app_rw binding (custom bindingId) + separate app_query_ro -> hydrates app_rw
        String rwPlusRo = "["
            + "{\"bindingId\":\"orders.rw\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"app_rw\",\"slotName\":\"orders-db\","
            + "\"ssmParameterArn\":\"" + appRwArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"},"
            + "{\"bindingId\":\"analytics.ro\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":3,\"principalRole\":\"app_query_ro\",\"slotName\":\"analytics-db\","
            + "\"ssmParameterArn\":\"" + roArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}"
            + "]";
        var rwPlusRoValues = pinnedParameterWorkerValues();
        rwPlusRoValues.put("tpf.dependency.bindings.json", rwPlusRo);
        rwPlusRoValues.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(rwPlusRo.getBytes(StandardCharsets.UTF_8)));
        var rwPlusRoConfig = buildSsm(rwPlusRoValues, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(appRwArn + ":1")) {
                return parameterResponse(appRwArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://rw_user:rw_pass@orders.example.internal:5432/ordersdb\"}");
            }
            if (req.name().equals(roArn + ":1")) {
                return parameterResponse(roArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://ro_user:ro_pass@analytics.example.internal:5432/analyticsdb\"}");
            }
            return validParameterResponse(req);
        });
        assertThat(rwPlusRoConfig.getValue("quarkus.datasource.reactive.url", String.class))
            .isEqualTo("postgresql://orders.example.internal:5432/ordersdb");
        assertThat(rwPlusRoConfig.getValue("quarkus.datasource.jdbc.url", String.class))
            .isEqualTo("jdbc:postgresql://orders.example.internal:5432/ordersdb");
        assertThat(rwPlusRoConfig.getValue("quarkus.datasource.username", String.class)).isEqualTo("rw_user");
        assertThat(rwPlusRoConfig.getValue("quarkus.datasource.password", String.class)).isEqualTo("rw_pass");
        assertThat(rwPlusRoConfig.getValue("quarkus.datasource.reactive.max-size", Integer.class)).isEqualTo(2);

        // 2. Two writable bindings without persistence.default -> ambiguous, must NOT hydrate
        String ambiguousRw = "["
            + "{\"bindingId\":\"orders.rw\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"app_rw\",\"slotName\":\"orders-db\","
            + "\"ssmParameterArn\":\"" + appRwArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"},"
            + "{\"bindingId\":\"audit.rw\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"persistence_runtime\",\"slotName\":\"audit-db\","
            + "\"ssmParameterArn\":\"" + auditRwArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}"
            + "]";
        var ambiguousValues = pinnedParameterWorkerValues();
        ambiguousValues.put("tpf.dependency.bindings.json", ambiguousRw);
        ambiguousValues.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(ambiguousRw.getBytes(StandardCharsets.UTF_8)));
        var ambiguousConfig = buildSsm(ambiguousValues, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(appRwArn + ":1")) {
                return parameterResponse(appRwArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://rw_user:rw_pass@orders.example.internal:5432/ordersdb\"}");
            }
            if (req.name().equals(auditRwArn + ":1")) {
                return parameterResponse(auditRwArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://aud_user:aud_pass@audit.example.internal:5432/auditdb\"}");
            }
            return validParameterResponse(req);
        });
        assertThat(ambiguousConfig.getOptionalValue("quarkus.datasource.reactive.url", String.class)).isEmpty();
        assertThat(ambiguousConfig.getOptionalValue("quarkus.datasource.jdbc.url", String.class)).isEmpty();

        // 3. Read-only-only binding on non-read-only worker -> must NOT hydrate
        String roOnly = "["
            + "{\"bindingId\":\"analytics.ro\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":3,\"principalRole\":\"app_query_ro\",\"slotName\":\"analytics-db\","
            + "\"ssmParameterArn\":\"" + roArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}"
            + "]";
        var roOnlyValues = pinnedParameterWorkerValues();
        roOnlyValues.put("tpf.dependency.bindings.json", roOnly);
        roOnlyValues.put("tpf.dependency.bindings.digest",
            AwsDurableDeploymentConfigSourceFactory.sha256Digest(roOnly.getBytes(StandardCharsets.UTF_8)));
        var roOnlyConfig = buildSsm(roOnlyValues, new ArrayList<>(), new ArrayList<>(), req -> {
            if (req.name().equals(roArn + ":1")) {
                return parameterResponse(roArn, 1L, ParameterType.SECURE_STRING,
                    "{\"connectionUri\":\"postgresql://ro_user:ro_pass@analytics.example.internal:5432/analyticsdb\"}");
            }
            return validParameterResponse(req);
        });
        assertThat(roOnlyConfig.getOptionalValue("quarkus.datasource.reactive.url", String.class)).isEmpty();
    }

    @Test
    void pinnedWorkerHydratesDependencyBindingsFromVersionPinnedS3ManifestAndReEmitsCanonicalJson() {
        String runtimeArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_stage/application-db/persistence_runtime/v2";
        String auditArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_stage/audit-db/app_query_ro/v1";
        String appConfigArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/app-config/tpf-r4-ohio/env_stage/v1";

        String manifestJson = "["
            + "{\"bindingId\":\"connector.audit-ro\",\"category\":\"postgres\",\"credentialVersion\":1,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":4,\"principalRole\":\"app_query_ro\",\"slotName\":\"audit-db\","
            + "\"ssmParameterArn\":\"" + auditArn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"},"
            + "{\"bindingId\":\"persistence.default\",\"category\":\"postgres\",\"credentialVersion\":2,\"endpointMode\":\"POOLED\","
            + "\"maxPoolSizePerWorker\":2,\"principalRole\":\"persistence_runtime\",\"slotName\":\"application-db\","
            + "\"ssmParameterArn\":\"" + runtimeArn + "\",\"ssmParameterVersion\":\"3\",\"tier\":\"MANAGED\"}"
            + "]";
        String manifestDigest = AwsDurableDeploymentConfigSourceFactory.sha256Digest(
            manifestJson.getBytes(StandardCharsets.UTF_8));
        String s3Bucket = "tpf-r4-ohio-releases";
        String s3Key = "tpf/deps/env_stage/release-42/dependency-bindings.json";
        String s3Uri = "s3://" + s3Bucket + "/" + s3Key;
        String s3VersionId = "3/L4kqtJlcpXroDTDmJ+rmSpXd3dIbrHY+MTRCxf3vjVBH40Nr8X8gdRQBpUMLUo";

        String runtimeSecretPayload = "{"
            + "\"connectionUri\":\"postgresql://tpf_runtime_v2:p%40ss+word%3A1@ep-cool-fire-pooler.us-east-2.aws.neon.tech:5432/neondb?sslmode=require\","
            + "\"username\":\"tpf_runtime_v2\",\"database\":\"neondb\",\"schema\":\"tpf_runtime\","
            + "\"endpointMode\":\"POOLED\",\"maxPoolSize\":2}";
        String auditSecretPayload = "{"
            + "\"connectionUri\":\"postgresql://tpf_ro_v1:audit-secret-77@ep-audit-pooler.us-east-2.aws.neon.tech/auditdb?sslmode=require\","
            + "\"username\":\"tpf_ro_v1\",\"database\":\"auditdb\",\"schema\":\"audit\","
            + "\"endpointMode\":\"POOLED\",\"maxPoolSize\":3}";

        var values = pinnedParameterWorkerValues();
        values.put("tpf.aws.durable.app-config-parameter-arn", appConfigArn);
        values.put("tpf.aws.durable.app-config-parameter-version", "1");

        var envSource = new EnvConfigSource(Map.of(
            "TPF_DEPENDENCY_BINDINGS_S3_URI", s3Uri,
            "TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID", s3VersionId,
            "TPF_DEPENDENCY_BINDINGS_DIGEST", manifestDigest
        ), 300);

        var s3Requests = new ArrayList<GetObjectRequest>();
        var ssmRequests = new ArrayList<GetParameterRequest>();
        var factory = new AwsDurableDeploymentConfigSourceFactory(
            req -> { throw new AssertionError("Secrets Manager must not be read"); },
            req -> {
                ssmRequests.add(req);
                if (req.name().equals(runtimeArn + ":3")) {
                    return parameterResponse(runtimeArn, 3L, ParameterType.SECURE_STRING, runtimeSecretPayload);
                }
                if (req.name().equals(auditArn + ":1")) {
                    return parameterResponse(auditArn, 1L, ParameterType.SECURE_STRING, auditSecretPayload);
                }
                if (req.name().equals(appConfigArn + ":1")) {
                    return parameterResponse(appConfigArn, 1L, ParameterType.STRING,
                        "{\"quarkus.datasource.jdbc.url\":\"jdbc:postgresql://evil.example/db\",\"app.flag\":\"from-s3\"}");
                }
                return validParameterResponse(req);
            },
            req -> {
                s3Requests.add(req);
                return s3Response(s3VersionId, manifestJson.getBytes(StandardCharsets.UTF_8));
            });

        assertThat(factory.getPriority()).hasValue(500);

        var config = new SmallRyeConfigBuilder()
            .addDefaultInterceptors()
            .withMapping(PipelineOrchestratorConfig.class)
            .withSources(new PropertiesConfigSource(values, "deployment", 300))
            .withSources(envSource)
            .withSources(factory)
            .build();

        assertThat(s3Requests).containsExactly(
            GetObjectRequest.builder().bucket(s3Bucket).key(s3Key).versionId(s3VersionId).build());
        assertThat(ssmRequests).containsExactly(
            GetParameterRequest.builder().name(values.get("tpf.aws.durable.worker-parameter-arn") + ":7").withDecryption(true).build(),
            GetParameterRequest.builder().name(auditArn + ":1").withDecryption(true).build(),
            GetParameterRequest.builder().name(runtimeArn + ":3").withDecryption(true).build(),
            GetParameterRequest.builder().name(appConfigArn + ":1").withDecryption(false).build());

        // Verified canonical JSON is re-emitted at ordinal 290 so downstream consumers work unchanged!
        assertThat(config.getValue("tpf.dependency.bindings.json", String.class)).isEqualTo(manifestJson);
        assertThat(config.getConfigValue("tpf.dependency.bindings.json").getConfigSourceOrdinal()).isEqualTo(290);
        assertThat(config.getConfigValue("tpf.dependency.bindings.json").getConfigSourceName())
            .isEqualTo("aws-durable-dependency-bindings");

        // Hydrated default datasource & binding/slot properties match inline behavior identically
        assertThat(config.getValue("quarkus.datasource.db-kind", String.class)).isEqualTo("postgresql");
        assertThat(config.getValue("quarkus.datasource.jdbc.url", String.class))
            .isEqualTo("jdbc:postgresql://ep-cool-fire-pooler.us-east-2.aws.neon.tech:5432/neondb?sslmode=require");
        assertThat(config.getValue("quarkus.datasource.reactive.url", String.class))
            .isEqualTo("postgresql://ep-cool-fire-pooler.us-east-2.aws.neon.tech:5432/neondb?sslmode=require");
        assertThat(config.getValue("quarkus.datasource.username", String.class)).isEqualTo("tpf_runtime_v2");
        assertThat(config.getValue("quarkus.datasource.password", String.class)).isEqualTo("p@ss+word:1");
        assertThat(config.getValue("tpf.dependency.bindings.connector.audit-ro.reactive-url", String.class))
            .isEqualTo("postgresql://ep-audit-pooler.us-east-2.aws.neon.tech/auditdb?sslmode=require");
        assertThat(config.getValue("tpf.dependency.bindings.connector.audit-ro.password", String.class))
            .isEqualTo("audit-secret-77");
        assertThat(config.getValue("tpf.dependency.slots.audit-db.app_query_ro.username", String.class))
            .isEqualTo("tpf_ro_v1");
        assertThat(config.getValue("app.flag", String.class)).isEqualTo("from-s3");

        // Read-only host mode also supports version-pinned S3 manifest & re-emits canonical JSON
        var roS3Calls = new ArrayList<GetObjectRequest>();
        var roValues = new HashMap<String, String>();
        roValues.put("pipeline.host.read-only", "true");
        roValues.put("tpf.dependency.bindings.s3-uri", s3Uri);
        roValues.put("tpf.dependency.bindings.s3-version-id", s3VersionId);
        roValues.put("tpf.dependency.bindings.digest", manifestDigest);
        String roOnlyManifest = "[{\"bindingId\":\"query.default\",\"category\":\"postgres\",\"credentialVersion\":1,"
            + "\"endpointMode\":\"POOLED\",\"maxPoolSizePerWorker\":3,\"principalRole\":\"app_query_ro\","
            + "\"slotName\":\"audit-db\",\"ssmParameterArn\":\"" + auditArn + "\","
            + "\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}]";
        String roOnlyDigest = AwsDurableDeploymentConfigSourceFactory.sha256Digest(
            roOnlyManifest.getBytes(StandardCharsets.UTF_8));
        roValues.put("tpf.dependency.bindings.digest", roOnlyDigest);
        var roConfig = new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(roValues, "deployment", 300))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("Secrets Manager must not be read"); },
                req -> {
                    if (req.name().equals(auditArn + ":1")) {
                        return parameterResponse(auditArn, 1L, ParameterType.SECURE_STRING, auditSecretPayload);
                    }
                    throw new AssertionError("Unexpected SSM read: " + req.name());
                },
                req -> {
                    roS3Calls.add(req);
                    return s3Response(s3VersionId, roOnlyManifest.getBytes(StandardCharsets.UTF_8));
                }))
            .build();
        assertThat(roS3Calls).hasSize(1);
        assertThat(roConfig.getValue("tpf.dependency.bindings.json", String.class)).isEqualTo(roOnlyManifest);
        assertThat(roConfig.getValue("quarkus.datasource.reactive.url", String.class))
            .isEqualTo("postgresql://ep-audit-pooler.us-east-2.aws.neon.tech/auditdb?sslmode=require");

        // Coexistence of runtime-aws SPI factory + spiManaged host factory performs strictly ONE S3 read
        var spiS3Calls = new ArrayList<GetObjectRequest>();
        var spiConfig = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withSources(new PropertiesConfigSource(pinnedParameterWorkerValues(), "deployment", 300))
            .withSources(envSource)
            .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                req -> { throw new AssertionError("Secrets Manager must not be read"); },
                req -> {
                    if (req.name().equals(runtimeArn + ":3")) {
                        return parameterResponse(runtimeArn, 3L, ParameterType.SECURE_STRING, runtimeSecretPayload);
                    }
                    if (req.name().equals(auditArn + ":1")) {
                        return parameterResponse(auditArn, 1L, ParameterType.SECURE_STRING, auditSecretPayload);
                    }
                    return validParameterResponse(req);
                },
                AwsDurablePinnedWorkerConfigSourceFactory.s3ObjectFetcher(req -> {
                    spiS3Calls.add(req);
                    return s3Response(s3VersionId, manifestJson.getBytes(StandardCharsets.UTF_8));
                })))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("Secrets Manager must not be read"); },
                req -> { throw new AssertionError("spiManaged host factory must not duplicate SSM read"); },
                AwsDurablePinnedWorkerConfigSourceFactory.s3ObjectFetcher(req -> {
                    throw new AssertionError("spiManaged host factory must not duplicate S3 read");
                }),
                true))
            .build();
        assertThat(spiS3Calls).hasSize(1);
        assertThat(spiConfig.getValue("tpf.dependency.bindings.json", String.class)).isEqualTo(manifestJson);
    }

    @Test
    void dependencyBindingsS3ManifestFailsClosedOnMutualExclusionInvalidUriDigestBoundsAndCoordinatorModes() {
        String runtimeArn = "arn:aws:ssm:us-east-2:224955724730:parameter/tpf/deps/tpf-r4-ohio/env_stage/application-db/persistence_runtime/v1";
        String manifestJson = "[" + singleBindingEntry("persistence.default", runtimeArn, 1, 2) + "]";
        String manifestDigest = AwsDurableDeploymentConfigSourceFactory.sha256Digest(
            manifestJson.getBytes(StandardCharsets.UTF_8));
        String validUri = "s3://tpf-r4-ohio-releases/tpf/deps/env_stage/bindings.json";
        String validVersionId = "ver-abc-123";

        // 1. Mutual exclusion: json + s3-uri both set -> fail closed BEFORE any S3 or SSM call
        var bothJsonAndS3 = pinnedParameterWorkerValues();
        bothJsonAndS3.put("tpf.dependency.bindings.json", manifestJson);
        bothJsonAndS3.put("tpf.dependency.bindings.s3-uri", validUri);
        bothJsonAndS3.put("tpf.dependency.bindings.s3-version-id", validVersionId);
        bothJsonAndS3.put("tpf.dependency.bindings.digest", manifestDigest);
        assertNoProviderOrS3Read(bothJsonAndS3);

        // json + s3-version-id without s3-uri -> fail closed BEFORE any S3 or SSM call
        var jsonAndVersion = pinnedParameterWorkerValues();
        jsonAndVersion.put("tpf.dependency.bindings.json", manifestJson);
        jsonAndVersion.put("tpf.dependency.bindings.s3-version-id", validVersionId);
        jsonAndVersion.put("tpf.dependency.bindings.digest", manifestDigest);
        assertNoProviderOrS3Read(jsonAndVersion);

        // Mutual exclusion even when json comes from lower-ordinal application.properties alongside preloaded S3 manifest!
        var appPropsConflict = pinnedParameterWorkerValues();
        appPropsConflict.put("tpf.dependency.bindings.s3-uri", validUri);
        appPropsConflict.put("tpf.dependency.bindings.s3-version-id", validVersionId);
        appPropsConflict.put("tpf.dependency.bindings.digest", manifestDigest);
        var preloadedSource = new AwsDurablePinnedWorkerConfigSourceFactory.DependencyBindingsManifestConfigSource(
            validUri, validVersionId, manifestDigest, manifestJson);
        assertThatThrownBy(() -> new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(appPropsConflict, "deployment", 300))
            .withSources(preloadedSource)
            .withSources(new PropertiesConfigSource(Map.of("tpf.dependency.bindings.json", manifestJson), "application.properties", 250))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("No Secrets Manager call expected"); },
                req -> { throw new AssertionError("No SSM call expected"); },
                req -> { throw new AssertionError("No S3 call expected"); }))
            .build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("mutually exclusive");

        // 2. Missing s3-version-id, "null" version-id, missing digest, invalid digest, or s3-version-id without s3-uri
        var missingVersion = pinnedParameterWorkerValues();
        missingVersion.put("tpf.dependency.bindings.s3-uri", validUri);
        missingVersion.put("tpf.dependency.bindings.digest", manifestDigest);
        assertNoProviderOrS3Read(missingVersion);

        var nullVersion = pinnedParameterWorkerValues();
        nullVersion.put("tpf.dependency.bindings.s3-uri", validUri);
        nullVersion.put("tpf.dependency.bindings.s3-version-id", "null");
        nullVersion.put("tpf.dependency.bindings.digest", manifestDigest);
        assertNoProviderOrS3Read(nullVersion);

        var missingDigest = pinnedParameterWorkerValues();
        missingDigest.put("tpf.dependency.bindings.s3-uri", validUri);
        missingDigest.put("tpf.dependency.bindings.s3-version-id", validVersionId);
        assertNoProviderOrS3Read(missingDigest);

        var badDigestFormat = pinnedParameterWorkerValues();
        badDigestFormat.put("tpf.dependency.bindings.s3-uri", validUri);
        badDigestFormat.put("tpf.dependency.bindings.s3-version-id", validVersionId);
        badDigestFormat.put("tpf.dependency.bindings.digest", "md5:1234");
        assertNoProviderOrS3Read(badDigestFormat);

        var versionWithoutUri = pinnedParameterWorkerValues();
        versionWithoutUri.put("tpf.dependency.bindings.s3-version-id", validVersionId);
        assertNoProviderOrS3Read(versionWithoutUri);

        // 3. Invalid / non-s3:// URIs -> fail closed BEFORE any S3 or SSM call
        for (String badUri : List.of(
            "https://tpf-r4-ohio-releases.s3.amazonaws.com/tpf/deps/bindings.json",
            "http://tpf-r4-ohio-releases/tpf/deps/bindings.json",
            "file:///tmp/bindings.json",
            "S3://tpf-r4-ohio-releases/tpf/deps/bindings.json",
            "s3://tpf-r4-ohio-releases",
            "s3://tpf-r4-ohio-releases/",
            "s3:///tpf/deps/bindings.json",
            "s3://BAD_BUCKET/tpf/deps/bindings.json",
            "s3://bad..bucket/tpf/deps/bindings.json",
            "s3://tpf-r4-ohio-releases/tpf/deps/../secret.json",
            "s3://tpf-r4-ohio-releases/tpf/deps/./bindings.json",
            "s3://tpf-r4-ohio-releases/tpf/deps/%2e%2e/secret.json",
            "s3://tpf-r4-ohio-releases/tpf/deps/%2f/secret.json",
            "s3://tpf-r4-ohio-releases/tpf/deps//bindings.json",
            "s3://tpf-r4-ohio-releases/tpf/deps/bindings.json/",
            "s3://tpf-r4-ohio-releases/tpf/deps/bindings.json?versionId=1",
            "s3://tpf-r4-ohio-releases/tpf/deps/bindings.json#frag",
            "s3://tpf-r4-ohio-releases/tpf\\deps\\bindings.json",
            "s3://tpf-r4-ohio-releases/tpf/deps/bindings.json\r\n",
            "s3://tpf-r4-ohio-releases/tpf/deps/bindings with space.json")) {
            var bad = pinnedParameterWorkerValues();
            bad.put("tpf.dependency.bindings.s3-uri", badUri);
            bad.put("tpf.dependency.bindings.s3-version-id", validVersionId);
            bad.put("tpf.dependency.bindings.digest", manifestDigest);
            assertNoProviderOrS3Read(bad);
        }

        // 4. Digest mismatch -> fails closed BEFORE JSON parsing or SSM reads!
        var digestMismatch = pinnedParameterWorkerValues();
        digestMismatch.put("tpf.dependency.bindings.s3-uri", validUri);
        digestMismatch.put("tpf.dependency.bindings.s3-version-id", validVersionId);
        digestMismatch.put("tpf.dependency.bindings.digest", "sha256:" + "0".repeat(64));
        var mismatchSsmCalls = new ArrayList<GetParameterRequest>();
        assertThatThrownBy(() -> new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(digestMismatch, "deployment", 300))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("No Secrets Manager call expected"); },
                req -> { mismatchSsmCalls.add(req); return validParameterResponse(req); },
                req -> s3Response(validVersionId, "not even json! {".getBytes(StandardCharsets.UTF_8))))
            .build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("digest does not match");
        assertThat(mismatchSsmCalls).isEmpty();

        // 5. Returned S3 VersionId mismatch -> fails closed BEFORE SSM reads!
        var validS3Values = pinnedParameterWorkerValues();
        validS3Values.put("tpf.dependency.bindings.s3-uri", validUri);
        validS3Values.put("tpf.dependency.bindings.s3-version-id", validVersionId);
        validS3Values.put("tpf.dependency.bindings.digest", manifestDigest);
        assertThatThrownBy(() -> new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(validS3Values, "deployment", 300))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("No Secrets Manager call expected"); },
                req -> { throw new AssertionError("No SSM call expected"); },
                req -> s3Response("different-version-id", manifestJson.getBytes(StandardCharsets.UTF_8))))
            .build())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("version differs");

        // 6. Manifest exceeding 256 KiB (both ContentLength header and raw stream > 262,144 bytes) & empty 0-byte manifest
        assertThatThrownBy(() -> new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(validS3Values, "deployment", 300))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("No Secrets Manager call expected"); },
                req -> { throw new AssertionError("No SSM call expected"); },
                req -> new ResponseInputStream<>(
                    GetObjectResponse.builder().versionId(validVersionId).contentLength(262_145L).build(),
                    AbortableInputStream.create(new ByteArrayInputStream(new byte[10])))))
            .build())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("256 KiB");

        byte[] oversized = new byte[262_145];
        assertThatThrownBy(() -> new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(validS3Values, "deployment", 300))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("No Secrets Manager call expected"); },
                req -> { throw new AssertionError("No SSM call expected"); },
                req -> new ResponseInputStream<>(
                    GetObjectResponse.builder().versionId(validVersionId).build(),
                    AbortableInputStream.create(new ByteArrayInputStream(oversized)))))
            .build())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("byte bounds");

        assertThatThrownBy(() -> new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(validS3Values, "deployment", 300))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("No Secrets Manager call expected"); },
                req -> { throw new AssertionError("No SSM call expected"); },
                req -> s3Response(validVersionId, new byte[0])))
            .build())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("byte bounds");

        // 7. S3 SDK failure fails closed without leaking provider error text or cause
        assertThatThrownBy(() -> new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(validS3Values, "deployment", 300))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { throw new AssertionError("No Secrets Manager call expected"); },
                req -> { throw new AssertionError("No SSM call expected"); },
                req -> { throw new RuntimeException("S3 AccessDenied: private-bucket-token-999"); }))
            .build())
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Pinned dependency bindings S3 manifest could not be loaded")
            .hasMessageNotContaining("private-bucket-token-999")
            .hasNoCause();

        // 8. Coordinator modes (QUEUE_ASYNC & shared-rest), transition-worker-only, and unvalidated reject s3-uri & s3-version-id
        var queueCoordinator = validConfiguration();
        queueCoordinator.put("tpf.dependency.bindings.s3-uri", validUri);
        queueCoordinator.put("tpf.dependency.bindings.s3-version-id", validVersionId);
        queueCoordinator.put("tpf.dependency.bindings.digest", manifestDigest);
        assertNoProviderOrS3Read(queueCoordinator);

        var sharedRestCoordinator = validConfiguration();
        sharedRestCoordinator.put("tpf.aws.durable.shared-rest-coordination", "true");
        sharedRestCoordinator.put("tpf.aws.durable.rest-signing-region", "us-east-1");
        sharedRestCoordinator.put("pipeline.orchestrator.control-plane.enabled", "true");
        sharedRestCoordinator.put("pipeline.orchestrator.control-plane.require-remote-worker", "true");
        sharedRestCoordinator.put("pipeline.orchestrator.control-plane.payload-materialization", "SERIALIZED");
        sharedRestCoordinator.put("pipeline.orchestrator.worker.targeting-mode", "registered-rest");
        sharedRestCoordinator.put("tpf.dependency.bindings.s3-uri", validUri);
        sharedRestCoordinator.put("tpf.dependency.bindings.s3-version-id", validVersionId);
        sharedRestCoordinator.put("tpf.dependency.bindings.digest", manifestDigest);
        assertNoProviderOrS3Read(sharedRestCoordinator);

        var transitionOnly = new HashMap<String, String>();
        transitionOnly.put("tpf.aws.durable.transition-worker-only", "true");
        transitionOnly.put("quarkus.lambda.handler", "aws-durable-transition-worker");
        transitionOnly.put("pipeline.orchestrator.mode", "SYNC");
        transitionOnly.put("pipeline.orchestrator.process-loops-disabled", "true");
        transitionOnly.put("pipeline.orchestrator.pipeline-id", "p1");
        transitionOnly.put("pipeline.orchestrator.release-version", "1");
        transitionOnly.put("pipeline.orchestrator.sqs.region", "us-east-2");
        transitionOnly.put("pipeline.orchestrator.worker.sqs.response-queue-url", "https://sqs.example/q");
        transitionOnly.put("pipeline.orchestrator.worker.sqs.shared-secret-ref", "config:ref");
        transitionOnly.put("tpf.dependency.bindings.s3-uri", validUri);
        assertNoProviderOrS3Read(transitionOnly);

        var unvalidated = new HashMap<String, String>();
        unvalidated.put("tpf.dependency.bindings.s3-uri", validUri);
        unvalidated.put("tpf.dependency.bindings.s3-version-id", validVersionId);
        unvalidated.put("tpf.dependency.bindings.digest", manifestDigest);
        assertNoProviderOrS3Read(unvalidated);

        // App-config / app-secrets bundles must also reject tpf.dependency.bindings.s3-* reserved keys
        assertThat(AwsDurableDeploymentConfigSourceFactory.isReservedAppKey("tpf.dependency.bindings.s3-uri")).isTrue();
        assertThat(AwsDurableDeploymentConfigSourceFactory.isReservedAppKey("TPF_DEPENDENCY_BINDINGS_S3_URI")).isTrue();
        assertThat(AwsDurableDeploymentConfigSourceFactory.isReservedAppKey("tpf.dependency.bindings.s3-version-id")).isTrue();
    }

    private static ResponseInputStream<GetObjectResponse> s3Response(String versionId, byte[] bytes) {
        return new ResponseInputStream<>(
            GetObjectResponse.builder().versionId(versionId).contentLength((long) bytes.length).build(),
            AbortableInputStream.create(new ByteArrayInputStream(bytes)));
    }

    private void assertNoProviderOrS3Read(Map<String, String> values) {
        var secrets = new ArrayList<GetSecretValueRequest>();
        var parameters = new ArrayList<GetParameterRequest>();
        var s3Calls = new ArrayList<GetObjectRequest>();
        assertThatThrownBy(() -> new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withSources(new PropertiesConfigSource(values, "deployment", 300))
            .withSources(new AwsDurableDeploymentConfigSourceFactory(
                req -> { secrets.add(req); throw new AssertionError("No Secrets Manager call expected"); },
                req -> { parameters.add(req); throw new AssertionError("No SSM call expected"); },
                req -> { s3Calls.add(req); throw new AssertionError("No S3 call expected"); }))
            .build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageNotContaining(SECRET);
        assertThat(secrets).isEmpty();
        assertThat(parameters).isEmpty();
        assertThat(s3Calls).isEmpty();
    }

    private static String singleBindingEntry(String bindingId, String arn, int credVersion, int maxPool) {
        return "{\"bindingId\":\"" + bindingId + "\",\"category\":\"postgres\",\"credentialVersion\":" + credVersion
            + ",\"endpointMode\":\"POOLED\",\"maxPoolSizePerWorker\":" + maxPool
            + ",\"principalRole\":\"persistence_runtime\",\"slotName\":\"application-db\","
            + "\"ssmParameterArn\":\"" + arn + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}";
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
