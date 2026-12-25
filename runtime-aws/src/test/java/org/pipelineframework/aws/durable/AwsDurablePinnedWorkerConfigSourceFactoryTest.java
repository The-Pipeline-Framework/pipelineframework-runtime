package org.pipelineframework.aws.durable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

import io.smallrye.config.ConfigSourceFactory;
import io.smallrye.config.EnvConfigSource;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.Test;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.ssm.model.GetParameterRequest;
import software.amazon.awssdk.services.ssm.model.GetParameterResponse;
import software.amazon.awssdk.services.ssm.model.Parameter;
import software.amazon.awssdk.services.ssm.model.ParameterType;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies zero-boilerplate worker App Config &amp; Secrets resolution directly from
 * {@code pipelineframework-runtime-aws} without {@code pipelineframework-aws-durable-coordination-host}.
 */
class AwsDurablePinnedWorkerConfigSourceFactoryTest {
    private static final String SIGNING_KEY = "a-pinned-signing-key-with-at-least-32-characters";
    private static final String WORKER_ARN =
        "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/worker-signing/example/worker";
    private static final String APP_CONFIG_ARN =
        "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/app-config/example/env1/v1";
    private static final String APP_SECRETS_ARN =
        "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/app-secrets/example/env1/v1";

    @Test
    void serviceLoaderDiscoversWorkerFactoryFromRuntimeAwsWithoutCoordinatorClasses() {
        var factories = ServiceLoader.load(ConfigSourceFactory.class).stream()
            .map(ServiceLoader.Provider::type)
            .toList();
        assertTrue(factories.contains(AwsDurablePinnedWorkerConfigSourceFactory.class),
            "runtime-aws must publish AwsDurablePinnedWorkerConfigSourceFactory via ServiceLoader");
        assertThrows(ClassNotFoundException.class,
            () -> Class.forName("org.pipelineframework.aws.durable.AwsDurableCoordinatorHandler"),
            "runtime-aws classpath must remain slim without coordinator handlers");
        assertEquals(AwsDurableBoundedWorkerStreamHandler.class.getName(),
            "org.pipelineframework.aws.durable.AwsDurableBoundedWorkerStreamHandler");
    }

    @Test
    void ordinaryLocalBuildPerformsZeroAwsReads() {
        var secretCalls = new ArrayList<GetSecretValueRequest>();
        var ssmCalls = new ArrayList<GetParameterRequest>();
        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                req -> { secretCalls.add(req); throw new AssertionError("No SecretsManager call expected"); },
                req -> { ssmCalls.add(req); throw new AssertionError("No SSM call expected"); }))
            .build();
        assertTrue(secretCalls.isEmpty());
        assertTrue(ssmCalls.isEmpty());
        assertFalse(config.getOptionalValue("tpf.aws.durable.worker-signing-key", String.class).isPresent());
    }

    @Test
    void resolvesPinnedAppConfigAndSecretsIntoMicroProfileConfigAndPreservesExpressions() {
        var env = pinnedWorkerEnv();
        env.put("TPF_AWS_DURABLE_APP_CONFIG_PARAMETER_ARN", APP_CONFIG_ARN);
        env.put("TPF_AWS_DURABLE_APP_CONFIG_PARAMETER_VERSION", "1");
        env.put("TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_ARN", APP_SECRETS_ARN);
        env.put("TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_VERSION", "2");

        String configJson = "{\"DEFAULT_MODEL\":\"gpt-4.1\",\"app.template\":\"hello-${user.name}\"}";
        String secretsJson = "{\"OPENAI_API_KEY\":\"sk-live-${not-an-expr}-999\"}";
        var ssmCalls = new ArrayList<GetParameterRequest>();

        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .addDefaultInterceptors()
            .withMapping(PipelineOrchestratorConfig.class)
            .withSources(new EnvConfigSource(env, 300))
            .withSources(new PropertiesConfigSource(Map.of("user.name", "MUST_NOT_EXPAND"), "defaults", 100))
            .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                req -> { throw new AssertionError("SecretsManager must not be called"); },
                req -> {
                    ssmCalls.add(req);
                    if (req.name().equals(APP_CONFIG_ARN + ":1")) {
                        return paramResponse(APP_CONFIG_ARN, 1L, ParameterType.STRING, configJson);
                    }
                    if (req.name().equals(APP_SECRETS_ARN + ":2")) {
                        return paramResponse(APP_SECRETS_ARN, 2L, ParameterType.SECURE_STRING, secretsJson);
                    }
                    return paramResponse(WORKER_ARN, 7L, ParameterType.SECURE_STRING, SIGNING_KEY);
                }))
            .build();

        assertEquals(3, ssmCalls.size());
        assertEquals("gpt-4.1", config.getValue("DEFAULT_MODEL", String.class));
        assertEquals("gpt-4.1", config.getValue("default.model", String.class));
        assertEquals("hello-${user.name}", config.getValue("app.template", String.class));
        assertEquals("sk-live-${not-an-expr}-999", config.getValue("OPENAI_API_KEY", String.class));
        assertEquals("sk-live-${not-an-expr}-999", config.getValue("openai.api-key", String.class));
        assertEquals(SIGNING_KEY, config.getValue("tpf.aws.durable.worker-signing-key", String.class));
        assertEquals("0.0.0.0", config.getValue("quarkus.http.host", String.class));
    }

    @Test
    void failsClosedWithClearNonSecretDiagnosticWhenBoundAppParameterCannotBeLoaded() {
        var env = pinnedWorkerEnv();
        env.put("TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_ARN", APP_SECRETS_ARN);
        env.put("TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_VERSION", "2");

        IllegalStateException failure = assertThrows(IllegalStateException.class, () ->
            new SmallRyeConfigBuilder()
                .withSources(new EnvConfigSource(env, 300))
                .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                    req -> { throw new AssertionError("SecretsManager must not be called"); },
                    req -> {
                        if (req.name().equals(APP_SECRETS_ARN + ":2")) {
                            throw new RuntimeException("AccessDeniedException: secret=super-secret-value-123");
                        }
                        return paramResponse(WORKER_ARN, 7L, ParameterType.SECURE_STRING, SIGNING_KEY);
                    }))
                .build());

        assertEquals("Pinned application parameter could not be loaded", failure.getMessage());
        assertFalse(failure.getMessage().contains("super-secret-value-123"),
            "Diagnostic must never leak provider error text or secret values");
        assertNull(failure.getCause(), "Provider exception must not be attached as cause");
    }

    @Test
    void failsClosedWhenAppParameterBoundWithoutPinnedRestWorkerFlag() {
        var env = Map.of(
            "TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_ARN", APP_SECRETS_ARN,
            "TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_VERSION", "1");

        var ssmCalls = new ArrayList<GetParameterRequest>();
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () ->
            new SmallRyeConfigBuilder()
                .withSources(new EnvConfigSource(env, 300))
                .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                    req -> { throw new AssertionError("No SecretsManager call expected"); },
                    req -> { ssmCalls.add(req); throw new AssertionError("No SSM call expected"); }))
                .build());

        assertTrue(failure.getMessage().contains("pinned-rest-worker=true"));
        assertTrue(ssmCalls.isEmpty());
    }

    @Test
    void expandsCompactConfigurationJsonForPinnedRestWorkersWithSingleSigningKeyRead() {
        var env = new HashMap<String, String>();
        env.put("TPF_AWS_DURABLE_PINNED_REST_WORKER", "true");
        env.put("TPF_AWS_DURABLE_REST_SIGNING_REGION", "us-east-2");
        env.put("TPF_AWS_DURABLE_WORKER_PARAMETER_ARN", WORKER_ARN);
        env.put("TPF_AWS_DURABLE_WORKER_PARAMETER_VERSION", "7");
        env.put("PIPELINE_ORCHESTRATOR_WORKER_REST_SERVER_ENABLED", "true");
        env.put("PIPELINE_ORCHESTRATOR_WORKER_ARTIFACT_ID", "worker-zip");
        env.put("PIPELINE_ORCHESTRATOR_WORKER_ARTIFACT_DIGEST", "sha256:abc123");
        env.put("TPF_AWS_DURABLE_CONFIGURATION", """
            {"mode":"SYNC","process-loops-disabled":"true","state-provider":"memory",\
            "releases.registry.provider":"memory","releases.storage.provider":"local",\
            "pipeline-id":"orders","release-version":"1.2.3"}""");

        var ssmCalls = new ArrayList<GetParameterRequest>();
        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withSources(new EnvConfigSource(env, 300))
            .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                req -> { throw new AssertionError("SecretsManager must not be called"); },
                req -> {
                    ssmCalls.add(req);
                    return paramResponse(WORKER_ARN, 7L, ParameterType.SECURE_STRING, SIGNING_KEY);
                }))
            .build();

        assertEquals(1, ssmCalls.size());
        assertEquals("SYNC", config.getValue("pipeline.orchestrator.mode", String.class));
        assertEquals("orders", config.getValue("pipeline.orchestrator.pipeline-id", String.class));
        assertEquals("1.2.3", config.getValue("pipeline.orchestrator.release-version", String.class));
        assertEquals(SIGNING_KEY, config.getValue("tpf.aws.durable.worker-signing-key", String.class));

        // Unsupported compact setting fails closed before any AWS read.
        env.put("TPF_AWS_DURABLE_CONFIGURATION", "{\"mode\":\"SYNC\",\"unsupported.key\":\"x\"}");
        ssmCalls.clear();
        assertThrows(IllegalArgumentException.class, () ->
            new SmallRyeConfigBuilder()
                .withSources(new EnvConfigSource(env, 300))
                .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                    req -> { throw new AssertionError("No SecretsManager call expected"); },
                    req -> { ssmCalls.add(req); throw new AssertionError("No SSM call expected"); }))
                .build());
        assertTrue(ssmCalls.isEmpty());
    }

    @Test
    void supportsReadOnlyHostModeDirectlyInRuntimeAwsWithoutCoordinatorHost() {
        var env = new HashMap<String, String>();
        env.put("PIPELINE_HOST_READ_ONLY", "true");
        env.put("TPF_AWS_DURABLE_PINNED_REST_WORKER", "false");
        env.put("TPF_AWS_DURABLE_APP_CONFIG_PARAMETER_ARN", APP_CONFIG_ARN);
        env.put("TPF_AWS_DURABLE_APP_CONFIG_PARAMETER_VERSION", "1");

        var ssmCalls = new ArrayList<GetParameterRequest>();
        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withSources(new EnvConfigSource(env, 300))
            .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                req -> { throw new AssertionError("SecretsManager must not be called"); },
                req -> {
                    ssmCalls.add(req);
                    if (req.name().equals(APP_CONFIG_ARN + ":1")) {
                        return paramResponse(APP_CONFIG_ARN, 1L, ParameterType.STRING, "{\"app.page.size\":\"25\"}");
                    }
                    throw new AssertionError("Unexpected SSM read: " + req.name());
                }))
            .build();

        assertEquals(1, ssmCalls.size());
        assertEquals("true", config.getValue("pipeline.host.read-only", String.class));
        assertEquals("true", config.getValue("pipeline.orchestrator.process-loops-disabled", String.class));
        assertEquals("false", config.getValue("pipeline.orchestrator.worker.rest.server-enabled", String.class));
        assertEquals("0.0.0.0", config.getValue("quarkus.http.host", String.class));
        assertEquals("25", config.getValue("app.page.size", String.class));
        assertTrue(config.getOptionalValue("tpf.aws.durable.worker-signing-key", String.class).isEmpty());
    }

    private static Map<String, String> pinnedWorkerEnv() {
        var env = new HashMap<String, String>();
        env.put("TPF_AWS_DURABLE_PINNED_REST_WORKER", "true");
        env.put("TPF_AWS_DURABLE_REST_SIGNING_REGION", "us-east-2");
        env.put("TPF_AWS_DURABLE_WORKER_PARAMETER_ARN", WORKER_ARN);
        env.put("TPF_AWS_DURABLE_WORKER_PARAMETER_VERSION", "7");
        env.put("PIPELINE_ORCHESTRATOR_MODE", "SYNC");
        env.put("PIPELINE_ORCHESTRATOR_PROCESS_LOOPS_DISABLED", "true");
        env.put("PIPELINE_ORCHESTRATOR_STATE_PROVIDER", "memory");
        env.put("PIPELINE_ORCHESTRATOR_RELEASES_REGISTRY_PROVIDER", "memory");
        env.put("PIPELINE_ORCHESTRATOR_RELEASES_STORAGE_PROVIDER", "local");
        env.put("PIPELINE_ORCHESTRATOR_WORKER_REST_SERVER_ENABLED", "true");
        env.put("PIPELINE_ORCHESTRATOR_WORKER_ARTIFACT_ID", "worker-zip");
        env.put("PIPELINE_ORCHESTRATOR_WORKER_ARTIFACT_DIGEST", "sha256:abc123");
        return env;
    }

    private static GetParameterResponse paramResponse(String arn, long version, ParameterType type, String value) {
        String name = "/" + arn.substring(arn.indexOf(":parameter/") + ":parameter/".length());
        return GetParameterResponse.builder()
            .parameter(Parameter.builder().arn(arn).name(name).version(version).type(type).value(value).build())
            .build();
    }
}
