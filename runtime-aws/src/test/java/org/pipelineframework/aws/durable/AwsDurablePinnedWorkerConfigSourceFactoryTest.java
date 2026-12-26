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
    private static final String QUERY_SIGNING_ARN =
        "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/query-signing/example/env1/v1";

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
        assertTrue(config.getOptionalValue("pipeline.host.read-query.guard-enabled", String.class).isEmpty());
        assertTrue(config.getOptionalValue("tpf.aws.read-query.signing-key", String.class).isEmpty());
    }

    @Test
    void readOnlyHostResolvesVersionPinnedQuerySigningSsmAtOrdinal500AndPreservesExpressions() {
        String exprSafeSecret = "query-key-${SENTINEL_MUST_NOT_EXPAND}-0123456789";
        var env = new HashMap<String, String>();
        env.put("PIPELINE_HOST_READ_ONLY", "true");
        env.put("PIPELINE_HOST_READ_QUERY_GUARD_ENABLED", "false");
        env.put("TPF_AWS_READ_QUERY_SIGNING_KEY", "lower-ordinal-key-must-be-overridden-0123456789");
        env.put("TPF_AWS_QUERY_SIGNING_PARAMETER_ARN", QUERY_SIGNING_ARN);
        env.put("TPF_AWS_QUERY_SIGNING_PARAMETER_VERSION", "3");
        env.put("SENTINEL_MUST_NOT_EXPAND", "EXPANDED_BUG");

        var ssmCalls = new ArrayList<GetParameterRequest>();
        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .addDefaultInterceptors()
            .withMapping(PipelineOrchestratorConfig.class)
            .withSources(new EnvConfigSource(env, 300))
            .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                req -> { throw new AssertionError("SecretsManager must not be called"); },
                req -> {
                    ssmCalls.add(req);
                    assertEquals(QUERY_SIGNING_ARN + ":3", req.name());
                    assertTrue(Boolean.TRUE.equals(req.withDecryption()));
                    return paramResponse(QUERY_SIGNING_ARN, 3L, ParameterType.SECURE_STRING, exprSafeSecret);
                }))
            .build();

        assertEquals(1, ssmCalls.size());
        assertEquals("true", config.getValue("pipeline.host.read-only", String.class));
        assertEquals("true", config.getValue("pipeline.host.read-query.guard-enabled", String.class));
        assertEquals(500, config.getConfigValue("pipeline.host.read-query.guard-enabled").getConfigSourceOrdinal());
        assertEquals(exprSafeSecret, config.getValue("tpf.aws.read-query.signing-key", String.class));
        assertEquals(500, config.getConfigValue("tpf.aws.read-query.signing-key").getConfigSourceOrdinal());
        assertTrue(config.getOptionalValue("quarkus.http.host", String.class).isEmpty(),
            "Query-signing opt-in alone must not override listener host outside Lambda");
        for (var source : config.getConfigSources()) {
            assertFalse(source.toString().contains(exprSafeSecret), "ConfigSource.toString() must not leak secret");
        }
    }

    @Test
    void readOnlyHostValidatesQuerySigningSsmParametersFailClosedAndProtectsReservedAppKeys() {
        // Partial pair (ARN without version, version without ARN) -> IllegalArgumentException, zero SSM calls
        for (Map<String, String> invalidEnv : List.of(
            Map.of("PIPELINE_HOST_READ_ONLY", "true", "TPF_AWS_QUERY_SIGNING_PARAMETER_ARN", QUERY_SIGNING_ARN),
            Map.of("PIPELINE_HOST_READ_ONLY", "true", "TPF_AWS_QUERY_SIGNING_PARAMETER_VERSION", "3"),
            Map.of("PIPELINE_HOST_READ_ONLY", "true",
                "TPF_AWS_QUERY_SIGNING_PARAMETER_ARN", "not-an-arn",
                "TPF_AWS_QUERY_SIGNING_PARAMETER_VERSION", "3"),
            Map.of("PIPELINE_HOST_READ_ONLY", "true",
                "TPF_AWS_QUERY_SIGNING_PARAMETER_ARN", QUERY_SIGNING_ARN + "/../other",
                "TPF_AWS_QUERY_SIGNING_PARAMETER_VERSION", "3"),
            Map.of("PIPELINE_HOST_READ_ONLY", "true",
                "TPF_AWS_QUERY_SIGNING_PARAMETER_ARN", QUERY_SIGNING_ARN,
                "TPF_AWS_QUERY_SIGNING_PARAMETER_VERSION", "0"),
            Map.of("PIPELINE_HOST_READ_ONLY", "true",
                "TPF_AWS_QUERY_SIGNING_PARAMETER_ARN", QUERY_SIGNING_ARN,
                "TPF_AWS_QUERY_SIGNING_PARAMETER_VERSION", "3",
                "TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_ARN", QUERY_SIGNING_ARN,
                "TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_VERSION", "1"),
            Map.of("TPF_AWS_QUERY_SIGNING_PARAMETER_ARN", QUERY_SIGNING_ARN,
                "TPF_AWS_QUERY_SIGNING_PARAMETER_VERSION", "3"))) {
            var ssmCalls = new ArrayList<GetParameterRequest>();
            assertThrows(IllegalArgumentException.class, () ->
                new SmallRyeConfigBuilder()
                    .withSources(new EnvConfigSource(invalidEnv, 300))
                    .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                        req -> { throw new AssertionError("No SecretsManager call expected"); },
                        req -> { ssmCalls.add(req); throw new AssertionError("No SSM call expected"); }))
                    .build(),
                "Expected fail-closed rejection for " + invalidEnv);
            assertTrue(ssmCalls.isEmpty(), "Must fail closed before SSM call for " + invalidEnv);
        }

        // Reject query-signing SSM parameters in pinned-rest-worker mode before any AWS call
        var pinnedWithQuery = pinnedWorkerEnv();
        pinnedWithQuery.put("TPF_AWS_QUERY_SIGNING_PARAMETER_ARN", QUERY_SIGNING_ARN);
        pinnedWithQuery.put("TPF_AWS_QUERY_SIGNING_PARAMETER_VERSION", "3");
        var pinnedSsmCalls = new ArrayList<GetParameterRequest>();
        assertThrows(IllegalArgumentException.class, () ->
            new SmallRyeConfigBuilder()
                .withSources(new EnvConfigSource(pinnedWithQuery, 300))
                .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                    req -> { throw new AssertionError("No SecretsManager call expected"); },
                    req -> { pinnedSsmCalls.add(req); throw new AssertionError("No SSM call expected"); }))
                .build());
        assertTrue(pinnedSsmCalls.isEmpty());

        // Reject invalid SSM responses (wrong type, wrong version, wrong ARN, bad secret length/chars, provider error)
        var validEnv = Map.of(
            "PIPELINE_HOST_READ_ONLY", "true",
            "TPF_AWS_QUERY_SIGNING_PARAMETER_ARN", QUERY_SIGNING_ARN,
            "TPF_AWS_QUERY_SIGNING_PARAMETER_VERSION", "3");
        for (GetParameterResponse badResp : List.of(
            paramResponse(QUERY_SIGNING_ARN, 3L, ParameterType.STRING, SIGNING_KEY),
            paramResponse(QUERY_SIGNING_ARN, 4L, ParameterType.SECURE_STRING, SIGNING_KEY),
            paramResponse(APP_SECRETS_ARN, 3L, ParameterType.SECURE_STRING, SIGNING_KEY),
            paramResponse(QUERY_SIGNING_ARN, 3L, ParameterType.SECURE_STRING, "too-short-key"),
            paramResponse(QUERY_SIGNING_ARN, 3L, ParameterType.SECURE_STRING, "a".repeat(257)),
            paramResponse(QUERY_SIGNING_ARN, 3L, ParameterType.SECURE_STRING, "a".repeat(32) + " secret-marker"))) {
            IllegalStateException failure = assertThrows(IllegalStateException.class, () ->
                new SmallRyeConfigBuilder()
                    .withSources(new EnvConfigSource(validEnv, 300))
                    .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                        req -> { throw new AssertionError("No SecretsManager call expected"); },
                        req -> badResp))
                    .build());
            assertFalse(failure.getMessage().contains(SIGNING_KEY));
            assertFalse(failure.getMessage().contains("secret-marker"));
        }

        // Provider exception never leaks provider message or cause
        IllegalStateException providerFailure = assertThrows(IllegalStateException.class, () ->
            new SmallRyeConfigBuilder()
                .withSources(new EnvConfigSource(validEnv, 300))
                .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                    req -> { throw new AssertionError("No SecretsManager call expected"); },
                    req -> { throw new RuntimeException("AccessDenied: secret-leak-999"); }))
                .build());
        assertEquals("Pinned query signing key could not be loaded", providerFailure.getMessage());
        assertFalse(providerFailure.getMessage().contains("secret-leak-999"));
        assertNull(providerFailure.getCause());

        // RESERVED_APP_PREFIXES blocks query-signing, read-query, and pipeline.host keys in app-config & app-secrets
        for (String reserved : List.of(
            "tpf.aws.query-signing.parameter-arn",
            "tpf.aws.query-signing.parameter-version",
            "TPF_AWS_QUERY_SIGNING_PARAMETER_ARN",
            "tpf.aws.read-query.signing-key",
            "TPF_AWS_READ_QUERY_SIGNING_KEY",
            "pipeline.host.read-query.guard-enabled",
            "PIPELINE_HOST_READ_QUERY_GUARD_ENABLED")) {
            assertTrue(AwsDurablePinnedWorkerConfigSourceFactory.isReservedAppKey(reserved),
                "Must reserve app key: " + reserved);
            assertThrows(IllegalStateException.class, () ->
                AwsDurablePinnedWorkerConfigSourceFactory.parseAppParameterBundle(
                    "{\"" + reserved + "\":\"false\"}", "app-config"));
            assertThrows(IllegalStateException.class, () ->
                AwsDurablePinnedWorkerConfigSourceFactory.parseAppParameterBundle(
                    "{\"" + reserved + "\":\"injected\"}", "app-secrets"));
        }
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
