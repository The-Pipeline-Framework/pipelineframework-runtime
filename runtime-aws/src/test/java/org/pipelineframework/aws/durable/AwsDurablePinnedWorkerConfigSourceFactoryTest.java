package org.pipelineframework.aws.durable;

import java.io.ByteArrayInputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.ServiceLoader;

import io.smallrye.config.ConfigSourceContext;
import io.smallrye.config.ConfigSourceFactory;
import io.smallrye.config.EnvConfigSource;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.eclipse.microprofile.config.spi.ConfigSource;
import org.eclipse.microprofile.config.spi.ConfigSourceProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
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
        var providers = ServiceLoader.load(ConfigSourceProvider.class).stream()
            .map(ServiceLoader.Provider::type)
            .toList();
        assertTrue(providers.contains(AwsDurableDependencyBindingsManifestConfigSourceProvider.class),
            "runtime-aws must publish AwsDurableDependencyBindingsManifestConfigSourceProvider via ServiceLoader");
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

    @Test
    void s3ManifestProviderExposesVerifiedJsonToDownstreamConfigSourceFactoryWithSingleS3Read() {
        String pgPrimaryArn =
            "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/tpf-r4-ohio/env_stage/primary-db/persistence_runtime/v1";
        String pgAuditArn =
            "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/tpf-r4-ohio/env_stage/audit-db/app_query_ro/v1";

        // Build a valid manifest that exceeds 4,096 bytes (proving S3 mode allows up to 256 KiB).
        var manifestEntries = new ArrayList<String>();
        manifestEntries.add("{\"bindingId\":\"persistence.default\",\"category\":\"postgres\",\"credentialVersion\":1,"
            + "\"endpointMode\":\"POOLED\",\"maxPoolSizePerWorker\":2,\"principalRole\":\"persistence_runtime\","
            + "\"slotName\":\"primary-db\",\"ssmParameterArn\":\"" + pgPrimaryArn + "\","
            + "\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}");
        manifestEntries.add("{\"bindingId\":\"connector.audit-ro\",\"category\":\"postgres\",\"credentialVersion\":1,"
            + "\"endpointMode\":\"POOLED\",\"maxPoolSizePerWorker\":3,\"principalRole\":\"app_query_ro\","
            + "\"slotName\":\"audit-db\",\"ssmParameterArn\":\"" + pgAuditArn + "\","
            + "\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}");
        // Pad with 10 additional unique bindings so canonical JSON is > 4,096 bytes while <= 12 entries.
        for (int i = 0; i < 10; i++) {
            String extraArn = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/tpf-r4-ohio/env_stage/"
                + "extra-service-slot-number-" + i + "-long-name/app_api_client/v1";
            manifestEntries.add("{\"bindingId\":\"connector.extra-service-slot-number-" + i
                + "-binding\",\"category\":\"ai.search\",\"credentialVersion\":1,"
                + "\"endpointMode\":\"DIRECT\",\"maxPoolSizePerWorker\":2,\"principalRole\":\"app_api_client\","
                + "\"slotName\":\"extra-service-slot-number-" + i + "-long-name\",\"ssmParameterArn\":\"" + extraArn
                + "\",\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}");
        }
        String manifestJson = "[" + String.join(",", manifestEntries) + "]";
        assertTrue(manifestJson.getBytes(StandardCharsets.UTF_8).length > 4096,
            "Test manifest should exceed Lambda's 4096 B env var ceiling");
        String manifestDigest = AwsDurablePinnedWorkerConfigSourceFactory.sha256Digest(
            manifestJson.getBytes(StandardCharsets.UTF_8));
        String s3Uri = "s3://tpf-releases-us-east-2/tpf/deps/tpf-r4-ohio/env_stage/bindings.json";
        String versionId = "v1-immutable-manifest-version";

        var env = pinnedWorkerEnv();
        env.put("TPF_DEPENDENCY_BINDINGS_S3_URI", s3Uri);
        env.put("TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID", versionId);
        env.put("TPF_DEPENDENCY_BINDINGS_DIGEST", manifestDigest);

        var s3Calls = new ArrayList<GetObjectRequest>();
        var s3Fetcher = AwsDurablePinnedWorkerConfigSourceFactory.s3ObjectFetcher(req -> {
            s3Calls.add(req);
            byte[] bytes = manifestJson.getBytes(StandardCharsets.UTF_8);
            return new ResponseInputStream<>(
                GetObjectResponse.builder().versionId(versionId).contentLength((long) bytes.length).build(),
                AbortableInputStream.create(new ByteArrayInputStream(bytes)));
        });

        // Simulate a downstream customer ConfigSourceFactory (like All Set's DatasourceActivationConfigSourceFactory)
        // at lower priority (245) that inspects context.getValue("tpf.dependency.bindings.json")!
        var seenByDownstream = new ArrayList<String>();
        ConfigSourceFactory downstreamFactory = new ConfigSourceFactory() {
            @Override
            public OptionalInt getPriority() {
                return OptionalInt.of(245);
            }

            @Override
            public Iterable<ConfigSource> getConfigSources(ConfigSourceContext context) {
                var jsonVal = context.getValue("tpf.dependency.bindings.json");
                if (jsonVal != null && jsonVal.getValue() != null && !jsonVal.getValue().isBlank()) {
                    seenByDownstream.add(jsonVal.getValue());
                    return List.of(new PropertiesConfigSource(
                        Map.of("quarkus.datasource.audit.active", "true"),
                        "downstream-datasource-activation",
                        245));
                }
                return List.of();
            }
        };

        var manifestProvider = new AwsDurableDependencyBindingsManifestConfigSourceProvider(
            (prop, envKey) -> env.get(envKey),
            s3Fetcher);

        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .addDefaultInterceptors()
            .withMapping(PipelineOrchestratorConfig.class)
            .withSources(new EnvConfigSource(env, 300))
            .withSources(manifestProvider)
            .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                req -> { throw new AssertionError("SecretsManager must not be called"); },
                req -> {
                    if (req.name().equals(WORKER_ARN + ":7")) {
                        return paramResponse(WORKER_ARN, 7L, ParameterType.SECURE_STRING, SIGNING_KEY);
                    }
                    if (req.name().equals(pgPrimaryArn + ":1")) {
                        return paramResponse(pgPrimaryArn, 1L, ParameterType.SECURE_STRING,
                            "{\"connectionUri\":\"postgresql://u_rw:pw_rw@ep-a-pooler.us-east-2.aws.neon.tech:5432/primarydb?sslmode=require\"}");
                    }
                    if (req.name().equals(pgAuditArn + ":1")) {
                        return paramResponse(pgAuditArn, 1L, ParameterType.SECURE_STRING,
                            "{\"connectionUri\":\"postgresql://u_ro:pw_ro@ep-b-pooler.us-east-2.aws.neon.tech:5432/auditdb?sslmode=require\"}");
                    }
                    String arn = req.name().substring(0, req.name().lastIndexOf(':'));
                    return paramResponse(arn, 1L, ParameterType.SECURE_STRING,
                        "{\"baseUrl\":\"https://api.example.com\",\"apiKey\":\"k_live_123\"}");
                },
                s3Fetcher))
            .withSources(downstreamFactory)
            .build();

        // Strictly ONE S3 GetObject call (no duplicate fetch between ConfigSourceProvider and ConfigSourceFactory)
        assertEquals(1, s3Calls.size());
        assertEquals("tpf-releases-us-east-2", s3Calls.getFirst().bucket());
        assertEquals("tpf/deps/tpf-r4-ohio/env_stage/bindings.json", s3Calls.getFirst().key());
        assertEquals(versionId, s3Calls.getFirst().versionId());

        // Downstream ConfigSourceFactory at priority 245 received the exact verified canonical JSON!
        assertEquals(List.of(manifestJson), seenByDownstream);
        assertEquals("true", config.getValue("quarkus.datasource.audit.active", String.class));

        // Final SmallRyeConfig also exposes tpf.dependency.bindings.json and hydrated datasource properties
        assertEquals(manifestJson, config.getValue("tpf.dependency.bindings.json", String.class));
        assertEquals("postgresql://ep-a-pooler.us-east-2.aws.neon.tech:5432/primarydb?sslmode=require",
            config.getValue("quarkus.datasource.reactive.url", String.class));
        assertEquals("postgresql://ep-b-pooler.us-east-2.aws.neon.tech:5432/auditdb?sslmode=require",
            config.getValue("tpf.dependency.bindings.connector.audit-ro.reactive-url", String.class));
    }

    @Test
    void s3ManifestProviderSkipsNonWorkerModesAndFailsClosedOnInvalidInputsBeforeAnyS3Call() {
        var s3Calls = new ArrayList<GetObjectRequest>();
        var s3Fetcher = AwsDurablePinnedWorkerConfigSourceFactory.s3ObjectFetcher(req -> {
            s3Calls.add(req);
            throw new AssertionError("No S3 call expected");
        });

        // Coordinator / unvalidated / conflicting / inline modes -> zero S3 calls and empty sources
        for (Map<String, String> skippedEnv : List.of(
            Map.of("TPF_DEPENDENCY_BINDINGS_S3_URI", "s3://bucket/k.json",
                "TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID", "v1",
                "TPF_DEPENDENCY_BINDINGS_DIGEST", "sha256:" + "a".repeat(64)),
            Map.of("TPF_AWS_DURABLE_PINNED_REST_WORKER", "true",
                "PIPELINE_HOST_READ_ONLY", "true",
                "TPF_DEPENDENCY_BINDINGS_S3_URI", "s3://bucket/k.json",
                "TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID", "v1",
                "TPF_DEPENDENCY_BINDINGS_DIGEST", "sha256:" + "a".repeat(64)),
            Map.of("TPF_AWS_DURABLE_PINNED_REST_WORKER", "true",
                "TPF_DEPENDENCY_BINDINGS_JSON", "[{}]",
                "TPF_DEPENDENCY_BINDINGS_DIGEST", "sha256:" + "a".repeat(64)))) {
            var provider = new AwsDurableDependencyBindingsManifestConfigSourceProvider(
                (prop, envKey) -> skippedEnv.get(envKey), s3Fetcher);
            var sources = provider.getConfigSources(getClass().getClassLoader());
            assertFalse(sources.iterator().hasNext(), "Must skip S3 preload for " + skippedEnv);
        }
        assertTrue(s3Calls.isEmpty());

        // Mutual exclusion & missing version/digest -> fail closed BEFORE any S3 call
        for (Map<String, String> badEnv : List.of(
            Map.of("TPF_AWS_DURABLE_PINNED_REST_WORKER", "true",
                "TPF_DEPENDENCY_BINDINGS_JSON", "[{}]",
                "TPF_DEPENDENCY_BINDINGS_S3_URI", "s3://bucket/k.json",
                "TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID", "v1",
                "TPF_DEPENDENCY_BINDINGS_DIGEST", "sha256:" + "a".repeat(64)),
            Map.of("TPF_AWS_DURABLE_PINNED_REST_WORKER", "true",
                "TPF_DEPENDENCY_BINDINGS_S3_URI", "s3://bucket/k.json",
                "TPF_DEPENDENCY_BINDINGS_DIGEST", "sha256:" + "a".repeat(64)),
            Map.of("TPF_AWS_DURABLE_PINNED_REST_WORKER", "true",
                "TPF_DEPENDENCY_BINDINGS_S3_URI", "s3://bucket/k.json",
                "TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID", "v1"),
            Map.of("TPF_AWS_DURABLE_PINNED_REST_WORKER", "true",
                "TPF_DEPENDENCY_BINDINGS_S3_URI", "https://bucket/k.json",
                "TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID", "v1",
                "TPF_DEPENDENCY_BINDINGS_DIGEST", "sha256:" + "a".repeat(64)))) {
            var provider = new AwsDurableDependencyBindingsManifestConfigSourceProvider(
                (prop, envKey) -> badEnv.get(envKey), s3Fetcher);
            assertThrows(IllegalArgumentException.class,
                () -> provider.getConfigSources(getClass().getClassLoader()),
                "Expected fail-closed rejection for " + badEnv);
        }
        assertTrue(s3Calls.isEmpty());
    }

    @Test
    void s3ManifestProviderHonorsApplicationPropertiesHostModeAndProfileOverrides(@TempDir Path tempDir) throws Exception {
        String auditArn =
            "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/tpf-r4-ohio/env_stage/audit-db/app_query_ro/v1";
        String manifestJson = "[{\"bindingId\":\"query.default\",\"category\":\"postgres\",\"credentialVersion\":1,"
            + "\"endpointMode\":\"POOLED\",\"maxPoolSizePerWorker\":2,\"principalRole\":\"app_query_ro\","
            + "\"slotName\":\"audit-db\",\"ssmParameterArn\":\"" + auditArn + "\","
            + "\"ssmParameterVersion\":\"1\",\"tier\":\"MANAGED\"}]";
        String manifestDigest = AwsDurablePinnedWorkerConfigSourceFactory.sha256Digest(
            manifestJson.getBytes(StandardCharsets.UTF_8));
        String s3Uri = "s3://tpf-releases-us-east-2/tpf/deps/env_stage/ro-bindings.json";
        String versionId = "ver-ro-1";

        // 1. Base application.properties sets pipeline.host.read-only=true (env does NOT set PIPELINE_HOST_READ_ONLY).
        Path baseDir = Files.createDirectory(tempDir.resolve("base-ro"));
        Files.writeString(baseDir.resolve("application.properties"),
            "pipeline.host.read-only=true\n", StandardCharsets.UTF_8);

        var env = Map.of(
            "TPF_DEPENDENCY_BINDINGS_S3_URI", s3Uri,
            "TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID", versionId,
            "TPF_DEPENDENCY_BINDINGS_DIGEST", manifestDigest);
        var s3Calls = new ArrayList<GetObjectRequest>();
        var s3Fetcher = AwsDurablePinnedWorkerConfigSourceFactory.s3ObjectFetcher(req -> {
            s3Calls.add(req);
            byte[] bytes = manifestJson.getBytes(StandardCharsets.UTF_8);
            return new ResponseInputStream<>(
                GetObjectResponse.builder().versionId(versionId).contentLength((long) bytes.length).build(),
                AbortableInputStream.create(new ByteArrayInputStream(bytes)));
        });

        var seenByDownstream = new ArrayList<String>();
        ConfigSourceFactory downstreamFactory = new ConfigSourceFactory() {
            @Override public OptionalInt getPriority() { return OptionalInt.of(245); }
            @Override public Iterable<ConfigSource> getConfigSources(ConfigSourceContext context) {
                var val = context.getValue("tpf.dependency.bindings.json");
                if (val != null && val.getValue() != null && !val.getValue().isBlank()) {
                    seenByDownstream.add(val.getValue());
                }
                return List.of();
            }
        };

        try (var cl = new URLClassLoader(new URL[] { baseDir.toUri().toURL() }, null)) {
            var provider = new AwsDurableDependencyBindingsManifestConfigSourceProvider(
                (prop, envKey) -> env.get(envKey), s3Fetcher);
            SmallRyeConfig config = new SmallRyeConfigBuilder()
                .forClassLoader(cl)
                .withSources(new PropertiesConfigSource(Map.of("pipeline.host.read-only", "true"), "application.properties", 250))
                .withSources(new EnvConfigSource(env, 300))
                .withSources(provider)
                .withSources(new AwsDurablePinnedWorkerConfigSourceFactory(
                    req -> { throw new AssertionError("SecretsManager must not be called"); },
                    req -> paramResponse(auditArn, 1L, ParameterType.SECURE_STRING,
                        "{\"connectionUri\":\"postgresql://u_ro:pw_ro@ep-b-pooler.us-east-2.aws.neon.tech:5432/auditdb?sslmode=require\"}"),
                    s3Fetcher))
                .withSources(downstreamFactory)
                .build();

            assertEquals(1, s3Calls.size(), "Single S3 read must satisfy both provider and factory");
            assertEquals(List.of(manifestJson), seenByDownstream,
                "Downstream ConfigSourceFactory must see verified JSON when read-only=true comes from application.properties");
            assertEquals(manifestJson, config.getValue("tpf.dependency.bindings.json", String.class));
        }

        // 2. Env var PIPELINE_HOST_READ_ONLY=false overrides application.properties pipeline.host.read-only=true -> 0 S3 calls.
        var envFalseOverride = new HashMap<>(env);
        envFalseOverride.put("PIPELINE_HOST_READ_ONLY", "false");
        s3Calls.clear();
        try (var cl = new URLClassLoader(new URL[] { baseDir.toUri().toURL() }, null)) {
            var provider = new AwsDurableDependencyBindingsManifestConfigSourceProvider(
                (prop, envKey) -> envFalseOverride.get(envKey), s3Fetcher);
            assertFalse(provider.getConfigSources(cl).iterator().hasNext());
            assertTrue(s3Calls.isEmpty());
        }

        // 3. Profile-scoped %prod.pipeline.host.read-only=true and application-<profile>.properties activate only for matching profile.
        Path profileDir = Files.createDirectory(tempDir.resolve("profile-ro"));
        Files.writeString(profileDir.resolve("application.properties"),
            "%dev.pipeline.host.read-only=true\n%prod.pipeline.host.read-only=true\n", StandardCharsets.UTF_8);
        Files.writeString(profileDir.resolve("application-cloud.properties"),
            "pipeline.host.read-only=true\n", StandardCharsets.UTF_8);

        try (var cl = new URLClassLoader(new URL[] { profileDir.toUri().toURL() }, null)) {
            // Default profile ("prod") activates via %prod.pipeline.host.read-only=true
            s3Calls.clear();
            var prodProvider = new AwsDurableDependencyBindingsManifestConfigSourceProvider(
                (prop, envKey) -> env.get(envKey), s3Fetcher);
            assertTrue(prodProvider.getConfigSources(cl).iterator().hasNext());
            assertEquals(1, s3Calls.size());

            // Explicit QUARKUS_PROFILE=cloud activates via application-cloud.properties
            s3Calls.clear();
            var cloudEnv = new HashMap<>(env);
            cloudEnv.put("QUARKUS_PROFILE", "cloud");
            var cloudProvider = new AwsDurableDependencyBindingsManifestConfigSourceProvider(
                (prop, envKey) -> cloudEnv.get(envKey), s3Fetcher);
            assertTrue(cloudProvider.getConfigSources(cl).iterator().hasNext());
            assertEquals(1, s3Calls.size());

            // Explicit QUARKUS_PROFILE=test does NOT activate (neither base nor test profile enables read-only)
            s3Calls.clear();
            var testEnv = new HashMap<>(env);
            testEnv.put("QUARKUS_PROFILE", "test");
            var testProvider = new AwsDurableDependencyBindingsManifestConfigSourceProvider(
                (prop, envKey) -> testEnv.get(envKey), s3Fetcher);
            assertFalse(testProvider.getConfigSources(cl).iterator().hasNext());
            assertTrue(s3Calls.isEmpty());
        }
    }

    @Test
    void s3ManifestProviderDetectsInlineJsonInApplicationPropertiesBeforeAnyS3Read(@TempDir Path tempDir) throws Exception {
        String s3Uri = "s3://tpf-releases-us-east-2/tpf/deps/env_stage/bindings.json";
        String versionId = "ver-1";
        String digest = "sha256:" + "a".repeat(64);
        var env = Map.of(
            "TPF_AWS_DURABLE_PINNED_REST_WORKER", "true",
            "TPF_DEPENDENCY_BINDINGS_S3_URI", s3Uri,
            "TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID", versionId,
            "TPF_DEPENDENCY_BINDINGS_DIGEST", digest);

        var s3Calls = new ArrayList<GetObjectRequest>();
        var failingS3 = AwsDurablePinnedWorkerConfigSourceFactory.s3ObjectFetcher(req -> {
            s3Calls.add(req);
            throw new AssertionError("Must fail closed on mutual exclusion before calling S3");
        });

        // 1. Base application.properties defines inline tpf.dependency.bindings.json alongside env S3 URI -> fail closed, 0 S3 calls.
        Path conflictBaseDir = Files.createDirectory(tempDir.resolve("conflict-base"));
        Files.writeString(conflictBaseDir.resolve("application.properties"),
            "tpf.dependency.bindings.json=[{}]\n", StandardCharsets.UTF_8);
        try (var cl = new URLClassLoader(new URL[] { conflictBaseDir.toUri().toURL() }, null)) {
            var provider = new AwsDurableDependencyBindingsManifestConfigSourceProvider(
                (prop, envKey) -> env.get(envKey), failingS3);
            IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> provider.getConfigSources(cl));
            assertTrue(failure.getMessage().contains("mutually exclusive"));
            assertTrue(s3Calls.isEmpty());
        }

        // 2. Active profile application-cloud.properties defines inline tpf.dependency.bindings.json -> fail closed, 0 S3 calls.
        Path conflictProfileDir = Files.createDirectory(tempDir.resolve("conflict-profile"));
        Files.writeString(conflictProfileDir.resolve("application.properties"),
            "%dev.tpf.dependency.bindings.json=[{}]\n", StandardCharsets.UTF_8);
        Files.writeString(conflictProfileDir.resolve("application-cloud.properties"),
            "tpf.dependency.bindings.json=[{}]\n", StandardCharsets.UTF_8);
        try (var cl = new URLClassLoader(new URL[] { conflictProfileDir.toUri().toURL() }, null)) {
            var cloudEnv = new HashMap<>(env);
            cloudEnv.put("QUARKUS_PROFILE", "cloud");
            var cloudProvider = new AwsDurableDependencyBindingsManifestConfigSourceProvider(
                (prop, envKey) -> cloudEnv.get(envKey), failingS3);
            IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> cloudProvider.getConfigSources(cl));
            assertTrue(failure.getMessage().contains("mutually exclusive"));
            assertTrue(s3Calls.isEmpty());

            // 3. Inactive %dev.tpf.dependency.bindings.json does NOT cause a false conflict under prod profile.
            String validJson = "[{\"bindingId\":\"persistence.default\"}]";
            String validDigest = AwsDurablePinnedWorkerConfigSourceFactory.sha256Digest(
                validJson.getBytes(StandardCharsets.UTF_8));
            var prodEnv = new HashMap<>(env);
            prodEnv.put("TPF_DEPENDENCY_BINDINGS_DIGEST", validDigest);
            var prodS3Calls = new ArrayList<GetObjectRequest>();
            var prodProvider = new AwsDurableDependencyBindingsManifestConfigSourceProvider(
                (prop, envKey) -> prodEnv.get(envKey),
                AwsDurablePinnedWorkerConfigSourceFactory.s3ObjectFetcher(req -> {
                    prodS3Calls.add(req);
                    byte[] bytes = validJson.getBytes(StandardCharsets.UTF_8);
                    return new ResponseInputStream<>(
                        GetObjectResponse.builder().versionId(versionId).contentLength((long) bytes.length).build(),
                        AbortableInputStream.create(new ByteArrayInputStream(bytes)));
                }));
            assertTrue(prodProvider.getConfigSources(cl).iterator().hasNext());
            assertEquals(1, prodS3Calls.size());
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
