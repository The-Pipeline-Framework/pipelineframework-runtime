package org.pipelineframework.aws.durable;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Function;

import io.smallrye.config.ConfigSourceContext;
import io.smallrye.config.ConfigSourceFactory;
import io.smallrye.config.ConfigValue;
import org.eclipse.microprofile.config.spi.ConfigSource;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.DependencyCredentialPayload;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.HttpApiKeyParts;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.ObjectStorageParts;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.ParsedDependencyBinding;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.PinnedParameter;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.PinnedSecrets;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.PostgresUriParts;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.RedisUriParts;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.S3ManifestLocation;
import org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory.S3ObjectFetcher;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueResponse;
import software.amazon.awssdk.services.ssm.SsmClient;
import software.amazon.awssdk.services.ssm.model.GetParameterRequest;
import software.amazon.awssdk.services.ssm.model.GetParameterResponse;

/** Validates the deployment-owned Lambda configuration before resolving pinned signing keys. */
public final class AwsDurableDeploymentConfigSourceFactory implements ConfigSourceFactory {
    private static final String PREFIX = AwsDurablePinnedWorkerConfigSourceFactory.PREFIX;
    private static final String ORCHESTRATOR = "pipeline.orchestrator.";
    private static final String DEPENDENCY_BINDINGS_JSON_PROPERTY =
        AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_JSON_PROPERTY;
    private static final String DEPENDENCY_BINDINGS_S3_URI_PROPERTY =
        AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_S3_URI_PROPERTY;
    private static final String DEPENDENCY_BINDINGS_S3_VERSION_ID_PROPERTY =
        AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_S3_VERSION_ID_PROPERTY;
    private static final String DEPENDENCY_BINDINGS_DIGEST_PROPERTY =
        AwsDurablePinnedWorkerConfigSourceFactory.DEPENDENCY_BINDINGS_DIGEST_PROPERTY;
    private static final String QUERY_SIGNING_PARAMETER_ARN_PROPERTY =
        AwsDurablePinnedWorkerConfigSourceFactory.QUERY_SIGNING_PARAMETER_ARN_PROPERTY;
    private static final String QUERY_SIGNING_PARAMETER_VERSION_PROPERTY =
        AwsDurablePinnedWorkerConfigSourceFactory.QUERY_SIGNING_PARAMETER_VERSION_PROPERTY;
    private static final int PINNED_SOURCE_ORDINAL = AwsDurablePinnedWorkerConfigSourceFactory.PINNED_SOURCE_ORDINAL;

    private final Function<GetSecretValueRequest, GetSecretValueResponse> secrets;
    private final Function<GetParameterRequest, GetParameterResponse> parameters;
    private final S3ObjectFetcher s3Objects;
    private final boolean spiManaged;

    public AwsDurableDeploymentConfigSourceFactory() {
        this(request -> {
            try (var client = SecretsManagerClient.builder()
                .overrideConfiguration(config -> config.apiCallTimeout(Duration.ofSeconds(15))
                    .apiCallAttemptTimeout(Duration.ofSeconds(5))).build()) {
                return client.getSecretValue(request);
            }
        }, request -> {
            try (var client = SsmClient.builder()
                .overrideConfiguration(config -> config.apiCallTimeout(Duration.ofSeconds(15))
                    .apiCallAttemptTimeout(Duration.ofSeconds(5))).build()) {
                return client.getParameter(request);
            }
        }, AwsDurablePinnedWorkerConfigSourceFactory.defaultS3ObjectFetcher(), true);
    }

    AwsDurableDeploymentConfigSourceFactory(Function<GetSecretValueRequest, GetSecretValueResponse> secrets) {
        this(secrets, request -> {
            throw new IllegalStateException("SSM reader was not supplied");
        }, unconfiguredS3ObjectFetcher(), false);
    }

    AwsDurableDeploymentConfigSourceFactory(
        Function<GetSecretValueRequest, GetSecretValueResponse> secrets,
        Function<GetParameterRequest, GetParameterResponse> parameters) {
        this(secrets, parameters, unconfiguredS3ObjectFetcher(), false);
    }

    AwsDurableDeploymentConfigSourceFactory(
        Function<GetSecretValueRequest, GetSecretValueResponse> secrets,
        Function<GetParameterRequest, GetParameterResponse> parameters,
        boolean spiManaged) {
        this(secrets, parameters, unconfiguredS3ObjectFetcher(), spiManaged);
    }

    AwsDurableDeploymentConfigSourceFactory(
        Function<GetSecretValueRequest, GetSecretValueResponse> secrets,
        Function<GetParameterRequest, GetParameterResponse> parameters,
        Function<GetObjectRequest, ResponseInputStream<GetObjectResponse>> s3Objects) {
        this(secrets, parameters, AwsDurablePinnedWorkerConfigSourceFactory.s3ObjectFetcher(s3Objects), false);
    }

    AwsDurableDeploymentConfigSourceFactory(
        Function<GetSecretValueRequest, GetSecretValueResponse> secrets,
        Function<GetParameterRequest, GetParameterResponse> parameters,
        S3ObjectFetcher s3Objects,
        boolean spiManaged) {
        this.secrets = Objects.requireNonNull(secrets);
        this.parameters = Objects.requireNonNull(parameters);
        this.s3Objects = Objects.requireNonNull(s3Objects);
        this.spiManaged = spiManaged;
    }

    private static S3ObjectFetcher unconfiguredS3ObjectFetcher() {
        return new S3ObjectFetcher() {
            @Override
            public <T> T fetch(GetObjectRequest request, Function<ResponseInputStream<GetObjectResponse>, T> reader) {
                throw new IllegalStateException("S3 reader was not supplied");
            }
        };
    }

    @Override
    public OptionalInt getPriority() {
        return OptionalInt.of(PINNED_SOURCE_ORDINAL);
    }

    @Override
    public Iterable<ConfigSource> getConfigSources(ConfigSourceContext originalContext) {
        if (AwsDurablePinnedWorkerConfigSourceFactory.isReadOnlyHost(originalContext)) {
            if (spiManaged) {
                // Handled once by AwsDurablePinnedWorkerConfigSourceFactory via runtime-aws SPI
                // to avoid duplicate SSM reads when both artifacts are on the classpath.
                return List.of();
            }
            return new AwsDurablePinnedWorkerConfigSourceFactory(secrets, parameters, s3Objects)
                .readOnlyHostSettings(originalContext);
        }
        if (value(originalContext, PREFIX + "transition-worker-only").filter("true"::equals).isPresent()) {
            validateTransitionWorkerOnly(originalContext);
            return List.of();
        }
        if (value(originalContext, PREFIX + "pinned-rest-worker").isPresent()) {
            requireEqual(originalContext, PREFIX + "pinned-rest-worker", "true");
            if (spiManaged) {
                // Handled once by AwsDurablePinnedWorkerConfigSourceFactory via runtime-aws SPI
                // (including compact tpf.aws.durable.configuration expansion) to avoid duplicate
                // SSM/Secrets reads when both artifacts are on the classpath.
                return List.of();
            }
            Map<String, String> settings = AwsDurablePinnedWorkerConfigSourceFactory.deploymentSettings(originalContext);
            ConfigSourceContext context = AwsDurablePinnedWorkerConfigSourceFactory.withDeploymentSettings(originalContext, settings);
            return new AwsDurablePinnedWorkerConfigSourceFactory(secrets, parameters, s3Objects)
                .resolvePinnedWorkerSettings(context, settings);
        }
        Map<String, String> settings = AwsDurablePinnedWorkerConfigSourceFactory.deploymentSettings(originalContext);
        ConfigSourceContext context = AwsDurablePinnedWorkerConfigSourceFactory.withDeploymentSettings(originalContext, settings);
        boolean http = value(context, PREFIX + "http.enabled").filter("true"::equals).isPresent();
        if (value(context, PREFIX + "deployment-validation").isEmpty()) {
            if (http || !settings.isEmpty() || List.of(PREFIX + "configuration", PREFIX + "shared-rest-coordination", PREFIX + "transition-worker-placement", PREFIX + "http.coordinator-function-family",
                PREFIX + "command-effect-table", PREFIX + "query-capture-table", PREFIX + "shared-circuit-table", PREFIX + "signing-source", PREFIX + "resume-token-parameter-arn", PREFIX + "worker-parameter-arn",
                PREFIX + "resume-token-parameter-version", PREFIX + "worker-parameter-version",
                PREFIX + "app-config-parameter-arn", PREFIX + "app-config-parameter-version",
                PREFIX + "app-secrets-parameter-arn", PREFIX + "app-secrets-parameter-version",
                QUERY_SIGNING_PARAMETER_ARN_PROPERTY, QUERY_SIGNING_PARAMETER_VERSION_PROPERTY,
                DEPENDENCY_BINDINGS_JSON_PROPERTY, DEPENDENCY_BINDINGS_S3_URI_PROPERTY,
                DEPENDENCY_BINDINGS_S3_VERSION_ID_PROPERTY, DEPENDENCY_BINDINGS_DIGEST_PROPERTY,
                PREFIX + "resume-token-secret-arn", PREFIX + "worker-secret-arn",
                PREFIX + "resume-token-secret-version", PREFIX + "worker-secret-version",
                "pipeline.orchestrator.resume-token-secret", "pipeline.orchestrator.worker.sqs.shared-secret",
                "pipeline.orchestrator.worker.sqs.shared-secret-ref")
                .stream().anyMatch(property -> value(context, property).isPresent())) {
                throw new IllegalArgumentException("AWS Durable deployment requires preflight validation");
            }
            return List.of(); // Plain coordinator packages and ordinary builds do not load application secrets.
        }
        requireEqual(context, PREFIX + "deployment-validation", "validated");
        requireEqual(context, "pipeline.orchestrator.mode", "QUEUE_ASYNC");
        requireEqual(context, "pipeline.orchestrator.coordination-host", "AWS_DURABLE");
        requireEqual(context, "pipeline.orchestrator.process-loops-disabled", "true");
        requireEqual(context, "pipeline.orchestrator.strict-startup", "true");
        String idempotencyPolicy = required(context, "pipeline.orchestrator.idempotency-policy");
        if (!Set.of("CLIENT_KEY_REQUIRED", "OPTIONAL_CLIENT_KEY").contains(idempotencyPolicy)) {
            throw new IllegalArgumentException("AWS Durable admission recovery requires a client key policy");
        }
        requireEqual(context, "pipeline.orchestrator.state-provider", "dynamo");
        requireEqual(context, "pipeline.orchestrator.dispatcher-provider", "sqs");
        requireEqual(context, "pipeline.orchestrator.sqs.local-loopback", "false");
        // Compact settings cannot hide an effective override of the pinned source.
        ConfigValue loopbackOverride = originalContext.getValue("pipeline.orchestrator.sqs.local-loopback");
        if (loopbackOverride != null && loopbackOverride.getConfigSourceOrdinal() >= PINNED_SOURCE_ORDINAL) {
            requireEqual(originalContext, "pipeline.orchestrator.sqs.local-loopback", "false");
        }
        requireEqual(context, "pipeline.orchestrator.dlq-provider", "sqs");
        requireEqual(context, "pipeline.orchestrator.releases.registry.provider", "dynamo");
        requireEqual(context, "pipeline.orchestrator.releases.storage.provider", "s3");
        for (String table : List.of("execution", "execution-key", "execution-payload", "await-interaction",
            "await-interaction-key", "await-completion-lifecycle", "await-unit", "await-admission", "release", "worker")) {
            if (!required(context, "pipeline.orchestrator.dynamo." + table + "-table")
                .matches("[A-Za-z0-9_.-]{3,255}")) {
                throw new IllegalArgumentException("Invalid semantic table configuration: " + table);
            }
        }
        for (String property : List.of("pipeline.orchestrator.releases.storage.s3.bucket",
            "pipeline.orchestrator.queue-url", "pipeline.orchestrator.dlq-url", PREFIX + "binding-table")) {
            required(context, property);
        }
        if (value(context, PREFIX + "shared-rest-coordination").isPresent()) {
            return sharedRestSettings(context, settings);
        }
        for (String property : List.of("pipeline.orchestrator.pipeline-id", "pipeline.orchestrator.release-version",
            "pipeline.orchestrator.worker.sqs.pipeline-id",
            "pipeline.orchestrator.worker.sqs.contract-version", "pipeline.orchestrator.worker.sqs.release-version",
            "pipeline.orchestrator.worker.sqs.artifact-id", "pipeline.orchestrator.worker.sqs.artifact-digest")) {
            required(context, property);
        }
        validateTransitionPlacement(context, originalContext);
        if (value(context, PREFIX + "release-isolation-mode").isPresent()) {
            requireEqual(context, PREFIX + "release-isolation-mode", "RETAINED_RELEASE_VERSIONS");
            requireEqual(context, PREFIX + "retained-validation", "validated");
            String handler = http ? value(context, "quarkus.lambda.handler").orElse("")
                : required(context, "quarkus.lambda.handler");
            if (Set.of("aws-durable-action", "aws-durable-work-item", "aws-durable-transition-worker", "aws-durable-await-completion").contains(handler)) {
                required(context, PREFIX + "entry-id");
            }
            if (Set.of("aws-durable-action", "aws-durable-due-work").contains(handler)) {
                required(context, PREFIX + "continuation-entry-id");
                if (!required(context, PREFIX + "action-function-family").matches(
                    "arn:[a-z0-9-]+:lambda:[a-z0-9-]+:[0-9]{12}:function:[A-Za-z0-9_-]+")) {
                    throw new IllegalArgumentException("Retained mode requires an exact Action function family");
                }
            }
            var compiled = new org.pipelineframework.orchestrator.release.PipelineContractDescriptorLoader().load()
                .orElseThrow(() -> new IllegalStateException("Retained mode requires actual compiled Contract metadata"));
            if (compiled.steps().isEmpty()) throw new IllegalStateException("Retained mode requires a compiled pipeline entry");
        }
        if (http && (!required(context, PREFIX + "http.coordinator-function-family").matches(
                "arn:[a-z0-9-]+:lambda:[a-z0-9-]+:[0-9]{12}:function:[A-Za-z0-9_-]+")
            || value(context, "quarkus.lambda.handler").filter(value -> !value.isBlank()).isPresent())) {
            throw new IllegalArgumentException("HTTP Durable admission requires a trusted coordinator family and the HTTP handler");
        }
        new AwsDurableHostLimits(
            Math.toIntExact(number(context, PREFIX + "estimated-operations")),
            number(context, PREFIX + "estimated-written-state-bytes"),
            Duration.ofSeconds(number(context, PREFIX + "execution-timeout-seconds")),
            Duration.ofDays(number(context, PREFIX + "retention-days")),
            Duration.ofSeconds(number(context, PREFIX + "worker-timeout-seconds")),
            Duration.ofSeconds(number(context, PREFIX + "sqs-visibility-seconds")));
        if (number(context, PREFIX + "callback-retention-seconds") <= 0
            || number(context, PREFIX + "action-timeout-seconds") <= 0
            || number(context, PREFIX + "action-timeout-seconds") > 900) {
            throw new IllegalArgumentException("Callback retention and bounded action timeout must be positive");
        }
        for (String property : List.of("pipeline.orchestrator.resume-token-secret",
            "pipeline.orchestrator.worker.sqs.shared-secret", "pipeline.orchestrator.worker.sqs.shared-secret-ref")) {
            if (value(context, property).isPresent()) {
                throw new IllegalArgumentException("Pinned deployment must not also configure " + property);
            }
        }
        rejectConfigured(context, "app-config-parameter-arn", "app-config-parameter-version",
            "app-secrets-parameter-arn", "app-secrets-parameter-version");
        rejectQuerySigningParameters(context);
        rejectDependencyBindings(context);
        var commandSettings = AwsDurablePinnedWorkerConfigSourceFactory.storeSettings(
            originalContext, "command-effect-table", "pipeline.command.effect-store");
        var querySettings = AwsDurablePinnedWorkerConfigSourceFactory.storeSettings(
            originalContext, "query-capture-table", "pipeline.query.capture-store");
        var sharedCircuitSettings = sharedCircuitTableSettings(context);
        // Validate both references before the first network call; absent or floating versions fail closed.
        String signingSource = value(context, PREFIX + "signing-source").orElse("SECRETS_MANAGER");
        String resume;
        String worker;
        if ("SECRETS_MANAGER".equals(signingSource)) {
            rejectConfigured(context, "resume-token-parameter-arn", "resume-token-parameter-version",
                "worker-parameter-arn", "worker-parameter-version");
            GetSecretValueRequest resumeRequest = AwsDurablePinnedWorkerConfigSourceFactory.request(context, "resume-token");
            GetSecretValueRequest workerRequest = AwsDurablePinnedWorkerConfigSourceFactory.request(context, "worker");
            resume = resolve(resumeRequest);
            worker = resolve(workerRequest);
        } else if ("SSM_STANDARD".equals(signingSource)) {
            rejectConfigured(context, "resume-token-secret-arn", "resume-token-secret-version",
                "worker-secret-arn", "worker-secret-version");
            PinnedParameter resumeRequest = AwsDurablePinnedWorkerConfigSourceFactory.parameterRequest(context, "resume-token");
            PinnedParameter workerRequest = AwsDurablePinnedWorkerConfigSourceFactory.parameterRequest(context, "worker");
            if (resumeRequest.arn().equals(workerRequest.arn())) {
                throw new IllegalArgumentException("Purpose-specific SSM parameters must be distinct");
            }
            resume = resolve(resumeRequest);
            worker = resolve(workerRequest);
        } else {
            throw new IllegalArgumentException("Unsupported AWS Durable signing source");
        }
        var resolved = new java.util.HashMap<>(settings);
        resolved.putAll(commandSettings);
        resolved.putAll(querySettings);
        resolved.putAll(sharedCircuitSettings);
        resolved.put("pipeline.orchestrator.resume-token-secret", resume);
        resolved.put("pipeline.orchestrator.worker.sqs.shared-secret", worker);
        return List.of(new PinnedSecrets(resolved));
    }

    private void validateTransitionWorkerOnly(ConfigSourceContext context) {
        requireEqual(context, "quarkus.lambda.handler", "aws-durable-transition-worker");
        requireEqual(context, ORCHESTRATOR + "mode", "SYNC");
        requireEqual(context, ORCHESTRATOR + "process-loops-disabled", "true");
        for (String name : List.of("pipeline-id", "release-version", "sqs.region",
            "worker.sqs.response-queue-url", "worker.sqs.shared-secret-ref")) {
            required(context, ORCHESTRATOR + name);
        }
        for (String suffix : List.of("configuration", "deployment-validation", "transition-worker-placement",
            "shared-rest-coordination", "pinned-rest-worker",
            "http.enabled", "http.coordinator-function-family", "entry-id", "release-isolation-mode",
            "retained-validation", "binding-table", "action-function-family", "continuation-entry-id",
            "command-effect-table", "query-capture-table", "shared-circuit-table", "signing-source", "resume-token-secret-arn",
            "resume-token-secret-version", "resume-token-parameter-arn", "resume-token-parameter-version",
            "worker-secret-arn", "worker-secret-version", "worker-parameter-arn", "worker-parameter-version",
            "app-config-parameter-arn", "app-config-parameter-version",
            "app-secrets-parameter-arn", "app-secrets-parameter-version")) {
            rejectTransitionWorkerSetting(context, PREFIX + suffix);
        }
        for (String suffix : List.of("queue-url", "dlq-url", "resume-token-secret", "worker.sqs.shared-secret",
            "worker.sqs.request-queue-url", "releases.storage.s3.bucket")) {
            rejectTransitionWorkerSetting(context, ORCHESTRATOR + suffix);
        }
        rejectTransitionWorkerSetting(context, QUERY_SIGNING_PARAMETER_ARN_PROPERTY);
        rejectTransitionWorkerSetting(context, QUERY_SIGNING_PARAMETER_VERSION_PROPERTY);
        rejectTransitionWorkerSetting(context, DEPENDENCY_BINDINGS_JSON_PROPERTY);
        rejectTransitionWorkerSetting(context, DEPENDENCY_BINDINGS_S3_URI_PROPERTY);
        rejectTransitionWorkerSetting(context, DEPENDENCY_BINDINGS_S3_VERSION_ID_PROPERTY);
        rejectTransitionWorkerSetting(context, DEPENDENCY_BINDINGS_DIGEST_PROPERTY);
        if (value(context, AwsDurablePinnedWorkerConfigSourceFactory.READ_ONLY_HOST_PROPERTY)
            .filter(v -> !v.isBlank() && !"false".equalsIgnoreCase(v.trim())).isPresent()) {
            throw new IllegalArgumentException(
                "Transition-only worker configuration forbids "
                    + AwsDurablePinnedWorkerConfigSourceFactory.READ_ONLY_HOST_PROPERTY);
        }
    }

    private void rejectTransitionWorkerSetting(ConfigSourceContext context, String name) {
        if (value(context, name).filter(setting -> !setting.isBlank()).isPresent()) {
            throw new IllegalArgumentException("Transition-only worker configuration forbids " + name);
        }
    }

    private Iterable<ConfigSource> sharedRestSettings(ConfigSourceContext context, Map<String, String> settings) {
        requireEqual(context, PREFIX + "shared-rest-coordination", "true");
        requireEqual(context, "pipeline.orchestrator.control-plane.enabled", "true");
        requireEqual(context, "pipeline.orchestrator.control-plane.require-remote-worker", "true");
        requireEqual(context, "pipeline.orchestrator.control-plane.payload-materialization", "SERIALIZED");
        requireEqual(context, "pipeline.orchestrator.worker.targeting-mode", "registered-rest");
        required(context, PREFIX + "rest-signing-region");
        rejectConfigured(context, "release-isolation-mode", "entry-id", "continuation-entry-id",
            "worker-secret-arn", "worker-secret-version", "worker-parameter-arn", "worker-parameter-version",
            "app-config-parameter-arn", "app-config-parameter-version",
            "app-secrets-parameter-arn", "app-secrets-parameter-version");
        rejectQuerySigningParameters(context);
        rejectDependencyBindings(context);
        var resolved = new java.util.HashMap<>(settings);
        resolved.putAll(coordinatorCommandEffectTableSettings(context));
        resolved.putAll(sharedCircuitTableSettings(context));
        resolved.putAll(coordinatorForeignDispatchIntentTableSettings(context));
        if (value(context, PREFIX + "refreshable-rest-targets").isPresent()) {
            requireEqual(context, PREFIX + "refreshable-rest-targets", "true");
            rejectConfigured(context, "rest-target-version", "resume-token-secret-arn", "resume-token-secret-version");
            routingKey(required(context, PREFIX + "rest-target-key"));
            required(context, PREFIX + "rest-worker-parameter-arn-prefix");
            resolved.put("pipeline.orchestrator.resume-token-secret",
                resolve(AwsDurablePinnedWorkerConfigSourceFactory.parameterRequest(context, "resume-token")));
            return List.of(new PinnedSecrets(resolved));
        }
        rejectConfigured(context, "resume-token-parameter-arn", "resume-token-parameter-version");
        var targetProperties = new java.util.Properties();
        try {
            targetProperties.load(new java.io.StringReader(readTargetProperties(context)));
        } catch (java.io.IOException invalid) {
            throw new IllegalArgumentException("Invalid shared REST target properties", invalid);
        }
        for (String key : targetProperties.stringPropertyNames()) {
            if (!key.startsWith("pipeline.orchestrator.worker.targets.")) {
                throw new IllegalArgumentException("Shared REST configuration accepts only registered worker targets");
            }
            String targetValue = targetProperties.getProperty(key);
            if (key.endsWith(".shared-secret-ref") || key.endsWith(".connector-shared-secret-ref")) {
                if (!targetValue.startsWith("config:" + PREFIX + "rest-credential.")) {
                    throw new IllegalArgumentException("Shared REST workers require an immutable credential reference");
                }
                String reference = targetValue.substring("config:".length());
                if (!resolved.containsKey(reference)) {
                    resolved.put(reference, resolve(restWorkerSecretRequest(reference)));
                }
            }
            resolved.put(key, targetValue);
        }
        resolved.put("pipeline.orchestrator.resume-token-secret",
            resolve(AwsDurablePinnedWorkerConfigSourceFactory.request(context, "resume-token")));
        return List.of(new PinnedSecrets(resolved));
    }

    static GetSecretValueRequest restWorkerSecretRequest(String reference) {
        int start = (PREFIX + "rest-credential.").length();
        int separator = reference.lastIndexOf('@');
        if (separator <= start) {
            throw new IllegalArgumentException("Shared REST credential requires an ARN and version");
        }
        return AwsDurablePinnedWorkerConfigSourceFactory.secretRequest(
            reference.substring(start, separator), reference.substring(separator + 1), "REST worker");
    }

    static String routingKey(String key) {
        if (!key.matches("tpf/rest-targets/[A-Za-z0-9._-]+[.]properties")) {
            throw new IllegalArgumentException("Invalid shared REST routing object key");
        }
        return key;
    }

    private String readTargetProperties(ConfigSourceContext context) throws java.io.IOException {
        var key = value(context, PREFIX + "rest-target-key");
        var version = value(context, PREFIX + "rest-target-version");
        if (key.isEmpty() && version.isEmpty()) return "";
        String objectKey = routingKey(key.orElseThrow(() ->
            new IllegalArgumentException("Invalid shared REST routing object key")));
        String versionId = version.filter(id -> !id.equals("null"))
            .orElseThrow(() -> new IllegalArgumentException("An immutable REST routing object version is required"));
        String bucket = required(context, "pipeline.orchestrator.releases.storage.s3.bucket");
        try (var client = S3Client.builder().overrideConfiguration(config -> config
            .apiCallTimeout(Duration.ofSeconds(15)).apiCallAttemptTimeout(Duration.ofSeconds(5))).build();
            var response = client.getObject(GetObjectRequest.builder().bucket(bucket).key(objectKey).versionId(versionId).build())) {
            if (!versionId.equals(response.response().versionId())) {
                throw new IllegalStateException("Shared REST routing object version differs from the publication");
            }
            byte[] bytes = response.readNBytes(262145);
            if (bytes.length > 262144) throw new IllegalArgumentException("Shared REST routing properties exceed 256 KiB");
            return new String(bytes, StandardCharsets.UTF_8);
        }
    }

    private void validateTransitionPlacement(ConfigSourceContext context, ConfigSourceContext original) {
        String placement = value(context, PREFIX + "transition-worker-placement").orElse("FUNCTION");
        String request = "pipeline.orchestrator.worker.sqs.request-queue-url";
        String response = "pipeline.orchestrator.worker.sqs.response-queue-url";
        switch (placement) {
            case "FUNCTION", "COMPUTE" -> {
                required(context, request);
                required(context, response);
            }
            case "IN_PROCESS" -> {
                for (String name : List.of(request, response, "pipeline.orchestrator.worker.rest.base-url",
                    "pipeline.orchestrator.worker.grpc.endpoint")) {
                    if (value(context, name).filter(v -> !v.isBlank()).isPresent()
                        || value(original, name).filter(v -> !v.isBlank()).isPresent()) {
                        throw new IllegalArgumentException("In-process placement forbids a remote worker: " + name);
                    }
                }
                if (value(context, "pipeline.orchestrator.worker.targeting-mode").filter("registered-rest"::equals).isPresent()
                    || value(context, "quarkus.lambda.handler").filter("aws-durable-transition-worker"::equals).isPresent()) {
                    throw new IllegalArgumentException("In-process placement forbids a remote transition handler");
                }
            }
            default -> throw new IllegalArgumentException("Unsupported transition worker placement");
        }
    }

    private Map<String, String> coordinatorCommandEffectTableSettings(ConfigSourceContext context) {
        var table = value(context, PREFIX + "command-effect-table").filter(v -> !v.isBlank());
        if (table.isEmpty()) {
            return Map.of();
        }
        if (!table.orElseThrow().matches("[A-Za-z0-9_.-]{3,255}")) {
            throw new IllegalArgumentException("Invalid durable table binding: command-effect-table");
        }
        String tableName = table.orElseThrow();
        String key = "pipeline.command.effect-store.coordinator.table";
        ConfigValue actual = context.getValue(key);
        if (actual != null && actual.getConfigSourceOrdinal() >= PINNED_SOURCE_ORDINAL
            && !tableName.equals(actual.getValue())) {
            throw new IllegalArgumentException(
                "Coordinator command-effect table conflicts with effective runtime configuration");
        }
        return Map.of(key, tableName);
    }

    private Map<String, String> sharedCircuitTableSettings(ConfigSourceContext context) {
        var table = value(context, PREFIX + "shared-circuit-table").filter(v -> !v.isBlank());
        if (table.isEmpty()) {
            return Map.of();
        }
        String tableName = table.orElseThrow();
        if (!tableName.matches("[A-Za-z0-9_.-]{3,255}")) {
            throw new IllegalArgumentException("Invalid durable table binding: shared-circuit-table");
        }
        String key = "pipeline.resilience.shared.dynamo-table";
        ConfigValue actual = context.getValue(key);
        if (actual != null && actual.getConfigSourceOrdinal() >= PINNED_SOURCE_ORDINAL
            && !tableName.equals(actual.getValue())) {
            throw new IllegalArgumentException(
                "Shared circuit table conflicts with effective runtime configuration");
        }
        var resolved = new java.util.HashMap<String, String>();
        resolved.put(key, tableName);
        String deferralKey = ORCHESTRATOR + "max-circuit-deferral";
        if (value(context, deferralKey).filter(v -> !v.isBlank()).isEmpty()) {
            resolved.put(deferralKey, "PT15M");
        }
        return Map.copyOf(resolved);
    }

    private Map<String, String> coordinatorForeignDispatchIntentTableSettings(ConfigSourceContext context) {
        var table = value(context, PREFIX + "foreign-dispatch-intent-table").filter(v -> !v.isBlank());
        if (table.isEmpty()) {
            return Map.of();
        }
        String tableName = table.orElseThrow();
        if (!tableName.matches("[A-Za-z0-9_.-]{3,255}")) {
            throw new IllegalArgumentException("Invalid durable table binding: foreign-dispatch-intent-table");
        }
        String storeKey = "pipeline.polyglot.dispatch-intent-store";
        String tableKey = "pipeline.polyglot.dispatch-intent-table";
        ConfigValue actualTable = context.getValue(tableKey);
        if (actualTable != null && actualTable.getConfigSourceOrdinal() >= PINNED_SOURCE_ORDINAL
            && !tableName.equals(actualTable.getValue())) {
            throw new IllegalArgumentException(
                "Coordinator foreign-dispatch-intent table conflicts with effective runtime configuration");
        }
        return Map.of(storeKey, "dynamo", tableKey, tableName);
    }

    private void rejectConfigured(ConfigSourceContext context, String... suffixes) {
        for (String suffix : suffixes) {
            if (value(context, PREFIX + suffix).isPresent()) {
                throw new IllegalArgumentException("Mixed AWS Durable signing sources are not allowed");
            }
        }
    }

    private void rejectQuerySigningParameters(ConfigSourceContext context) {
        if (value(context, QUERY_SIGNING_PARAMETER_ARN_PROPERTY).filter(v -> !v.isBlank()).isPresent()
            || value(context, QUERY_SIGNING_PARAMETER_VERSION_PROPERTY).filter(v -> !v.isBlank()).isPresent()) {
            throw new IllegalArgumentException(
                "AWS query signing parameters are permitted only in read-only host mode");
        }
    }

    private void rejectDependencyBindings(ConfigSourceContext context) {
        if (value(context, DEPENDENCY_BINDINGS_JSON_PROPERTY).filter(v -> !v.isBlank()).isPresent()
            || value(context, DEPENDENCY_BINDINGS_S3_URI_PROPERTY).filter(v -> !v.isBlank()).isPresent()
            || value(context, DEPENDENCY_BINDINGS_S3_VERSION_ID_PROPERTY).filter(v -> !v.isBlank()).isPresent()
            || value(context, DEPENDENCY_BINDINGS_DIGEST_PROPERTY).filter(v -> !v.isBlank()).isPresent()) {
            throw new IllegalArgumentException("Dependency bindings are permitted only on pinned REST workers");
        }
    }

    private String resolve(PinnedParameter request) {
        final GetParameterResponse response;
        try {
            response = parameters.apply(request.read());
        } catch (RuntimeException failure) {
            throw new IllegalStateException("Pinned deployment signing key could not be loaded");
        }
        return verifiedParameter(request, response);
    }

    private String resolve(GetSecretValueRequest request) {
        final GetSecretValueResponse response;
        try {
            response = secrets.apply(request);
        } catch (RuntimeException failure) {
            throw new IllegalStateException("Pinned deployment signing key could not be loaded");
        }
        return AwsDurablePinnedWorkerConfigSourceFactory.verifiedSecret(request, response);
    }

    // Delegating static compatibility entry points for coordinator callers and tests.
    static PinnedParameter parameterRequest(String arn, String versionText, String purpose) {
        return AwsDurablePinnedWorkerConfigSourceFactory.parameterRequest(arn, versionText, purpose);
    }

    static PinnedParameter parameterRequest(String arn, String versionText, String purpose, boolean decrypt) {
        return AwsDurablePinnedWorkerConfigSourceFactory.parameterRequest(arn, versionText, purpose, decrypt);
    }

    static String verifiedParameter(PinnedParameter request, GetParameterResponse response) {
        return AwsDurablePinnedWorkerConfigSourceFactory.verifiedParameter(request, response);
    }

    static S3ManifestLocation parseDependencyBindingsS3Uri(String rawUri, String rawVersionId) {
        return AwsDurablePinnedWorkerConfigSourceFactory.parseDependencyBindingsS3Uri(rawUri, rawVersionId);
    }

    static List<ParsedDependencyBinding> parseDependencyBindings(
        String rawJson,
        String rawDigest,
        PinnedParameter workerParameter,
        PinnedParameter appConfigParameter,
        PinnedParameter appSecretsParameter) {
        return AwsDurablePinnedWorkerConfigSourceFactory.parseDependencyBindings(
            rawJson, rawDigest, workerParameter, appConfigParameter, appSecretsParameter);
    }

    static DependencyCredentialPayload parseDependencyCredentialPayload(String rawJson) {
        return AwsDurablePinnedWorkerConfigSourceFactory.parseDependencyCredentialPayload(rawJson);
    }

    static DependencyCredentialPayload parseDependencyCredentialPayload(String rawJson, String category) {
        return AwsDurablePinnedWorkerConfigSourceFactory.parseDependencyCredentialPayload(rawJson, category);
    }

    static RedisUriParts parseRedisUri(String rawUri, String tier, DependencyCredentialPayload payload) {
        return AwsDurablePinnedWorkerConfigSourceFactory.parseRedisUri(rawUri, tier, payload);
    }

    static ObjectStorageParts parseObjectStoragePayload(DependencyCredentialPayload payload) {
        return AwsDurablePinnedWorkerConfigSourceFactory.parseObjectStoragePayload(payload);
    }

    static HttpApiKeyParts parseHttpApiKeyPayload(DependencyCredentialPayload payload, String tier) {
        return AwsDurablePinnedWorkerConfigSourceFactory.parseHttpApiKeyPayload(payload, tier);
    }

    static PostgresUriParts parsePostgresUri(
        String rawUri, String tier, String endpointMode, DependencyCredentialPayload payload) {
        return AwsDurablePinnedWorkerConfigSourceFactory.parsePostgresUri(rawUri, tier, endpointMode, payload);
    }

    static String percentDecodeUriComponent(String raw) {
        return AwsDurablePinnedWorkerConfigSourceFactory.percentDecodeUriComponent(raw);
    }

    static String percentEncodeUriComponent(String value) {
        return AwsDurablePinnedWorkerConfigSourceFactory.percentEncodeUriComponent(value);
    }

    static String sha256Digest(byte[] utf8) {
        return AwsDurablePinnedWorkerConfigSourceFactory.sha256Digest(utf8);
    }

    static Map<String, String> parseAppParameterBundle(String rawJson, String purpose) {
        return AwsDurablePinnedWorkerConfigSourceFactory.parseAppParameterBundle(rawJson, purpose);
    }

    static boolean isReservedAppKey(String key) {
        return AwsDurablePinnedWorkerConfigSourceFactory.isReservedAppKey(key);
    }

    static String normalizeAppKey(String key) {
        return AwsDurablePinnedWorkerConfigSourceFactory.normalizeAppKey(key);
    }

    private void requireEqual(ConfigSourceContext context, String name, String expected) {
        if (!required(context, name).equals(expected)) {
            throw new IllegalArgumentException("Unsupported deployment configuration: " + name);
        }
    }

    private long number(ConfigSourceContext context, String name) {
        try {
            return Long.parseLong(required(context, name));
        } catch (NumberFormatException failure) {
            throw new IllegalArgumentException("Invalid deployment limit: " + name);
        }
    }

    private String required(ConfigSourceContext context, String name) {
        return Optional.ofNullable(context.getValue(name))
            .filter(config -> !config.isDefault())
            .map(ConfigValue::getValue).filter(v -> !v.isBlank())
            .orElseThrow(() -> new IllegalArgumentException("Explicit deployment configuration required: " + name));
    }

    private Optional<String> value(ConfigSourceContext context, String name) {
        return Optional.ofNullable(context.getValue(name)).map(ConfigValue::getValue);
    }
}
