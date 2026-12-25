package org.pipelineframework.aws.durable;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import io.smallrye.config.ConfigSourceContext;
import io.smallrye.config.ConfigSourceFactory;
import io.smallrye.config.ConfigValue;
import org.eclipse.microprofile.config.spi.ConfigSource;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueResponse;
import software.amazon.awssdk.services.ssm.SsmClient;
import software.amazon.awssdk.services.ssm.model.GetParameterRequest;
import software.amazon.awssdk.services.ssm.model.GetParameterResponse;
import software.amazon.awssdk.services.ssm.model.ParameterType;

/** Validates the deployment-owned Lambda configuration before resolving pinned signing keys. */
public final class AwsDurableDeploymentConfigSourceFactory implements ConfigSourceFactory {
    private static final String PREFIX = "tpf.aws.durable.";
    private static final String ORCHESTRATOR = "pipeline.orchestrator.";
    private static final String DEPENDENCY_BINDINGS_JSON_PROPERTY = "tpf.dependency.bindings.json";
    private static final String DEPENDENCY_BINDINGS_DIGEST_PROPERTY = "tpf.dependency.bindings.digest";
    private static final String DEPENDENCY_PREFIX = "tpf.dependency.";
    private static final int PINNED_SOURCE_ORDINAL = 500;
    private static final int DEPENDENCY_BINDINGS_SOURCE_ORDINAL = 290;
    private static final int APP_SECRETS_SOURCE_ORDINAL = 280;
    private static final int APP_CONFIG_SOURCE_ORDINAL = 270;
    private static final int MAX_APP_BUNDLE_ENTRIES = 64;
    private static final int MAX_DEPENDENCY_BINDINGS = 12;
    private static final int MAX_POOL_SIZE_PER_WORKER = 32;
    private static final int MAX_SSM_STANDARD_BYTES = 4096;
    private static final String APP_KEY_PATTERN = "^[A-Za-z][A-Za-z0-9._-]{0,127}$";
    private static final String DEPENDENCY_BINDING_ID_PATTERN = "^[A-Za-z0-9._-]{1,128}$";
    private static final String DEPENDENCY_SLOT_PATTERN = "^[a-z][a-z0-9-]{1,63}$";
    private static final String DEPENDENCY_CATEGORY_PATTERN = "^[A-Za-z0-9._-]{1,64}$";
    private static final String DEPENDENCY_ROLE_PATTERN = "^[a-z][a-z0-9_]{1,63}$";
    private static final String SHA256_DIGEST_PATTERN = "^sha256:[0-9a-f]{64}$";
    private static final String HTTP_HEADER_NAME_PATTERN = "^[A-Za-z0-9-]{1,64}$";
    private static final String HTTP_AUTH_SCHEME_PATTERN = "^[A-Za-z0-9._-]{1,32}$";
    private static final Set<String> RESERVED_APP_PREFIXES = Set.of(
        "pipeline.orchestrator.", "tpf.aws.durable.", "tpf.dependency.",
        "quarkus.lambda.", "quarkus.http.", "aws.", "lambda.", "java.", "jdk.");
    private final Function<GetSecretValueRequest, GetSecretValueResponse> secrets;
    private final Function<GetParameterRequest, GetParameterResponse> parameters;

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
        });
    }

    AwsDurableDeploymentConfigSourceFactory(Function<GetSecretValueRequest, GetSecretValueResponse> secrets) {
        this(secrets, request -> {
            throw new IllegalStateException("SSM reader was not supplied");
        });
    }

    AwsDurableDeploymentConfigSourceFactory(Function<GetSecretValueRequest, GetSecretValueResponse> secrets,
        Function<GetParameterRequest, GetParameterResponse> parameters) {
        this.secrets = Objects.requireNonNull(secrets);
        this.parameters = Objects.requireNonNull(parameters);
    }

    @Override
    public Iterable<ConfigSource> getConfigSources(ConfigSourceContext originalContext) {
        if (value(originalContext, PREFIX + "transition-worker-only").filter("true"::equals).isPresent()) {
            validateTransitionWorkerOnly(originalContext);
            return List.of();
        }
        Map<String, String> settings = deploymentSettings(originalContext);
        ConfigSourceContext context = new ConfigSourceContext() {
            @Override public ConfigValue getValue(String name) {
                return settings.containsKey(name)
                    ? ConfigValue.builder().withName(name).withValue(settings.get(name))
                        .withConfigSourceName("aws-durable-deployment-settings").withConfigSourceOrdinal(PINNED_SOURCE_ORDINAL).build()
                    : originalContext.getValue(name);
            }
            @Override public java.util.Iterator<String> iterateNames() { return originalContext.iterateNames(); }
        };
        boolean http = value(context, PREFIX + "http.enabled").filter("true"::equals).isPresent();
        if (value(context, PREFIX + "pinned-rest-worker").isPresent()) {
            requireEqual(context, PREFIX + "pinned-rest-worker", "true");
            return pinnedWorkerSettings(context, settings);
        }
        if (value(context, PREFIX + "deployment-validation").isEmpty()) {
            if (http || !settings.isEmpty() || List.of(PREFIX + "configuration", PREFIX + "shared-rest-coordination", PREFIX + "transition-worker-placement", PREFIX + "http.coordinator-function-family",
                PREFIX + "command-effect-table", PREFIX + "query-capture-table", PREFIX + "signing-source", PREFIX + "resume-token-parameter-arn", PREFIX + "worker-parameter-arn",
                PREFIX + "resume-token-parameter-version", PREFIX + "worker-parameter-version",
                PREFIX + "app-config-parameter-arn", PREFIX + "app-config-parameter-version",
                PREFIX + "app-secrets-parameter-arn", PREFIX + "app-secrets-parameter-version",
                DEPENDENCY_BINDINGS_JSON_PROPERTY, DEPENDENCY_BINDINGS_DIGEST_PROPERTY,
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
        rejectDependencyBindings(context);
        var commandSettings = storeSettings(originalContext, "command-effect-table", "pipeline.command.effect-store");
        var querySettings = storeSettings(originalContext, "query-capture-table", "pipeline.query.capture-store");
        // Validate both references before the first network call; absent or floating versions fail closed.
        String signingSource = value(context, PREFIX + "signing-source").orElse("SECRETS_MANAGER");
        String resume;
        String worker;
        if ("SECRETS_MANAGER".equals(signingSource)) {
            rejectConfigured(context, "resume-token-parameter-arn", "resume-token-parameter-version",
                "worker-parameter-arn", "worker-parameter-version");
            GetSecretValueRequest resumeRequest = request(context, "resume-token");
            GetSecretValueRequest workerRequest = request(context, "worker");
            resume = resolve(resumeRequest);
            worker = resolve(workerRequest);
        } else if ("SSM_STANDARD".equals(signingSource)) {
            rejectConfigured(context, "resume-token-secret-arn", "resume-token-secret-version",
                "worker-secret-arn", "worker-secret-version");
            PinnedParameter resumeRequest = parameterRequest(context, "resume-token");
            PinnedParameter workerRequest = parameterRequest(context, "worker");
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
            "command-effect-table", "query-capture-table", "signing-source", "resume-token-secret-arn",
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
        rejectTransitionWorkerSetting(context, DEPENDENCY_BINDINGS_JSON_PROPERTY);
        rejectTransitionWorkerSetting(context, DEPENDENCY_BINDINGS_DIGEST_PROPERTY);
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
        rejectDependencyBindings(context);
        var resolved = new java.util.HashMap<>(settings);
        resolved.putAll(coordinatorCommandEffectTableSettings(context));
        if (value(context, PREFIX + "refreshable-rest-targets").isPresent()) {
            requireEqual(context, PREFIX + "refreshable-rest-targets", "true");
            rejectConfigured(context, "rest-target-version", "resume-token-secret-arn", "resume-token-secret-version");
            routingKey(required(context, PREFIX + "rest-target-key"));
            required(context, PREFIX + "rest-worker-parameter-arn-prefix");
            resolved.put("pipeline.orchestrator.resume-token-secret", resolve(parameterRequest(context, "resume-token")));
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
            if (key.endsWith(".shared-secret-ref")) {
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
        resolved.put("pipeline.orchestrator.resume-token-secret", resolve(request(context, "resume-token")));
        return List.of(new PinnedSecrets(resolved));
    }

    static GetSecretValueRequest restWorkerSecretRequest(String reference) {
        int start = (PREFIX + "rest-credential.").length();
        int separator = reference.lastIndexOf('@');
        if (separator <= start) {
            throw new IllegalArgumentException("Shared REST credential requires an ARN and version");
        }
        return secretRequest(reference.substring(start, separator), reference.substring(separator + 1), "REST worker");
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

    private Iterable<ConfigSource> pinnedWorkerSettings(ConfigSourceContext context, Map<String, String> settings) {
        requireEqual(context, "pipeline.orchestrator.mode", "SYNC");
        requireEqual(context, "pipeline.orchestrator.process-loops-disabled", "true");
        requireEqual(context, "pipeline.orchestrator.state-provider", "memory");
        requireEqual(context, "pipeline.orchestrator.releases.registry.provider", "memory");
        requireEqual(context, "pipeline.orchestrator.releases.storage.provider", "local");
        rejectConfigured(context, "resume-token-secret-arn", "resume-token-secret-version",
            "resume-token-parameter-arn", "resume-token-parameter-version", "binding-table", "entry-id");
        for (String property : List.of("pipeline.orchestrator.resume-token-secret",
            "pipeline.orchestrator.worker.sqs.shared-secret", "pipeline.orchestrator.worker.sqs.shared-secret-ref",
            "pipeline.orchestrator.releases.storage.s3.bucket")) {
            if (value(context, property).isPresent()) {
                throw new IllegalArgumentException("Pinned worker must not also configure " + property);
            }
        }
        requireEqual(context, "pipeline.orchestrator.worker.rest.server-enabled", "true");
        required(context, PREFIX + "rest-signing-region");
        required(context, "pipeline.orchestrator.worker.artifact-id");
        required(context, "pipeline.orchestrator.worker.artifact-digest");
        if (value(context, PREFIX + "command-effect-table").filter(v -> !v.isBlank()).isPresent()
            && value(context, "pipeline.command.effect-store.provider")
                .map(String::trim)
                .filter("coordinator"::equalsIgnoreCase)
                .isPresent()) {
            throw new IllegalArgumentException(
                "Pinned worker cannot combine tpf.aws.durable.command-effect-table with pipeline.command.effect-store.provider=coordinator");
        }
        var commandSettings = storeSettings(context, "command-effect-table", "pipeline.command.effect-store");
        var resolved = new java.util.HashMap<>(settings);
        resolved.putAll(commandSettings);
        boolean useParameter = value(context, PREFIX + "worker-parameter-arn").isPresent()
            || value(context, PREFIX + "worker-parameter-version").isPresent();
        if (useParameter) {
            rejectConfigured(context, "worker-secret-arn", "worker-secret-version");
        }
        // Validate all SSM/Secrets requests before performing any network call.
        PinnedParameter workerParameter = useParameter ? parameterRequest(context, "worker") : null;
        GetSecretValueRequest workerSecret = useParameter ? null : request(context, "worker");
        PinnedParameter appConfigParameter = optionalParameterRequest(context, "app-config", false);
        PinnedParameter appSecretsParameter = optionalParameterRequest(context, "app-secrets", true);
        List<ParsedDependencyBinding> dependencyBindings = optionalDependencyBindings(
            context, workerParameter, appConfigParameter, appSecretsParameter);
        if (workerParameter != null) {
            if (appConfigParameter != null && workerParameter.arn().equals(appConfigParameter.arn())) {
                throw new IllegalArgumentException("App config parameter must be distinct from worker signing parameter");
            }
            if (appSecretsParameter != null && workerParameter.arn().equals(appSecretsParameter.arn())) {
                throw new IllegalArgumentException("App secrets parameter must be distinct from worker signing parameter");
            }
        }
        if (appConfigParameter != null && appSecretsParameter != null
            && appConfigParameter.arn().equals(appSecretsParameter.arn())) {
            throw new IllegalArgumentException("App config and app secrets parameters must be distinct");
        }
        resolved.put(PREFIX + "worker-signing-key", workerParameter != null
            ? resolve(workerParameter) : resolve(workerSecret));
        // Pinned REST workers serve AWS Lambda Function URL traffic whose Host header is
        // *.lambda-url.<region>.on.aws. Quarkus 4 enables strict loopback-only Host validation
        // whenever quarkus.http.host=127.0.0.1 is inherited from app defaults, silently rejecting
        // real Function URL probes with HTTP 400. Force 0.0.0.0 inside the virtual HTTP bridge.
        resolved.put("quarkus.http.host", "0.0.0.0");
        var sources = new java.util.ArrayList<ConfigSource>(4);
        sources.add(new PinnedSecrets(resolved));
        Map<String, String> dependencyProperties = dependencyBindings.isEmpty() ? Map.of()
            : resolveDependencyBindings(dependencyBindings);
        if (!dependencyProperties.isEmpty()) {
            sources.add(new DependencyBindingsConfigSource(dependencyProperties));
        }
        Map<String, String> appConfigEntries = appConfigParameter == null ? Map.of()
            : parseAppParameterBundle(resolveAppParameter(appConfigParameter, ParameterType.STRING), "app-config");
        Map<String, String> appSecretEntries = appSecretsParameter == null ? Map.of()
            : parseAppParameterBundle(resolveAppParameter(appSecretsParameter, ParameterType.SECURE_STRING), "app-secrets");
        if (!appConfigEntries.isEmpty() && !appSecretEntries.isEmpty()) {
            var configNormalized = new java.util.HashSet<String>();
            for (String key : appConfigEntries.keySet()) {
                configNormalized.add(normalizeAppKey(key));
            }
            for (String key : appSecretEntries.keySet()) {
                if (configNormalized.contains(normalizeAppKey(key))) {
                    throw new IllegalStateException("App config and app secrets must not define overlapping keys");
                }
            }
        }
        if (!appSecretEntries.isEmpty()) {
            sources.add(new AppParameterConfigSource("aws-durable-app-secrets", appSecretEntries, APP_SECRETS_SOURCE_ORDINAL));
        }
        if (!appConfigEntries.isEmpty()) {
            sources.add(new AppParameterConfigSource("aws-durable-app-config", appConfigEntries, APP_CONFIG_SOURCE_ORDINAL));
        }
        return List.copyOf(sources);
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

    private Map<String, String> storeSettings(ConfigSourceContext context, String binding, String prefix) {
        var table = value(context, PREFIX + binding).filter(v -> !v.isBlank());
        if (table.isEmpty()) return Map.of();
        if (!table.orElseThrow().matches("[A-Za-z0-9_.-]{3,255}"))
            throw new IllegalArgumentException("Invalid durable table binding: " + binding);
        var pinned = Map.of(prefix + ".provider", "dynamo", prefix + ".dynamo.table", table.orElseThrow());
        for (var entry : pinned.entrySet()) {
            ConfigValue actual = context.getValue(entry.getKey());
            if (actual != null && actual.getConfigSourceOrdinal() >= PINNED_SOURCE_ORDINAL
                && !entry.getValue().equals(actual.getValue()))
                throw new IllegalArgumentException("Durable table binding conflicts with effective runtime configuration: " + binding);
        }
        return pinned;
    }

    private Map<String, String> deploymentSettings(ConfigSourceContext context) {
        Optional<String> encoded = value(context, PREFIX + "configuration");
        if (encoded.isEmpty()) {
            return Map.of();
        }
        Set<String> allowed = Set.of("mode", "strict-startup", "state-provider", "dispatcher-provider", "dlq-provider", "sqs.local-loopback",
            "pipeline-id", "release-version", "idempotency-policy", "coordination-host", "process-loops-disabled", "queue-url", "dlq-url",
            "dynamo.region", "dynamo.execution-table", "dynamo.execution-key-table", "dynamo.execution-payload-table",
            "dynamo.await-interaction-table", "dynamo.await-interaction-key-table", "dynamo.await-completion-lifecycle-table", "dynamo.await-unit-table",
            "dynamo.await-admission-table", "dynamo.release-table", "dynamo.worker-table", "releases.registry.provider",
            "releases.storage.provider", "releases.storage.s3.bucket", "worker.sqs.pipeline-id",
            "worker.sqs.contract-version", "worker.sqs.release-version", "worker.sqs.artifact-id",
            "worker.sqs.artifact-digest", "worker.sqs.visibility-timeout",
            "worker.sqs.request-queue-url", "worker.sqs.response-queue-url");
        try {
            var mapper = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();
            var object = mapper.readTree(encoded.orElseThrow());
            if (!object.isObject()) throw new IllegalArgumentException("Deployment settings must be an object");
            var settings = new java.util.HashMap<String, String>();
            for (var entry : object.properties()) {
                if (!allowed.contains(entry.getKey()) || !entry.getValue().isString()) {
                    throw new IllegalArgumentException("Unsupported deployment setting");
                }
                settings.put("pipeline.orchestrator." + entry.getKey(), entry.getValue().asString());
            }
            return Map.copyOf(settings);
        } catch (Exception invalid) {
            throw new IllegalArgumentException("Invalid AWS Durable deployment settings");
        }
    }

    private GetSecretValueRequest request(ConfigSourceContext context, String purpose) {
        String arn = required(context, PREFIX + purpose + "-secret-arn");
        String version = required(context, PREFIX + purpose + "-secret-version");
        return secretRequest(arn, version, purpose);
    }

    private static GetSecretValueRequest secretRequest(String arn, String version, String purpose) {
        if (!arn.matches("arn:[a-z-]+:secretsmanager:[a-z0-9-]+:[0-9]{12}:secret:[A-Za-z0-9/_+=.@-]+-[A-Za-z0-9]{6}")
            || !version.matches("[A-Za-z0-9-]{32,64}")) {
            throw new IllegalArgumentException("A full Secrets Manager ARN and immutable version are required for " + purpose);
        }
        return GetSecretValueRequest.builder().secretId(arn).versionId(version).build();
    }

    private void rejectConfigured(ConfigSourceContext context, String... suffixes) {
        for (String suffix : suffixes) {
            if (value(context, PREFIX + suffix).isPresent()) {
                throw new IllegalArgumentException("Mixed AWS Durable signing sources are not allowed");
            }
        }
    }

    private void rejectDependencyBindings(ConfigSourceContext context) {
        if (value(context, DEPENDENCY_BINDINGS_JSON_PROPERTY).filter(v -> !v.isBlank()).isPresent()
            || value(context, DEPENDENCY_BINDINGS_DIGEST_PROPERTY).filter(v -> !v.isBlank()).isPresent()) {
            throw new IllegalArgumentException("Dependency bindings are permitted only on pinned REST workers");
        }
    }

    static List<ParsedDependencyBinding> parseDependencyBindings(
        String rawJson,
        String rawDigest,
        PinnedParameter workerParameter,
        PinnedParameter appConfigParameter,
        PinnedParameter appSecretsParameter) {
        byte[] utf8 = rawJson.getBytes(StandardCharsets.UTF_8);
        if (utf8.length == 0 || utf8.length > MAX_SSM_STANDARD_BYTES) {
            throw new IllegalArgumentException("Pinned dependency bindings JSON exceeds allowed byte bounds");
        }
        if (rawDigest == null || !rawDigest.matches(SHA256_DIGEST_PATTERN)) {
            throw new IllegalArgumentException("Pinned dependency bindings digest must match ^sha256:[0-9a-f]{64}$");
        }
        String computed = sha256Digest(utf8);
        if (!MessageDigest.isEqual(computed.getBytes(StandardCharsets.UTF_8), rawDigest.getBytes(StandardCharsets.UTF_8))) {
            throw new IllegalArgumentException("Pinned dependency bindings digest does not match JSON payload");
        }
        final JsonNode root;
        try {
            var mapper = JsonMapper.builder(JsonFactory.builder()
                .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                .build()).build();
            root = mapper.readTree(rawJson);
        } catch (Exception invalid) {
            throw new IllegalArgumentException("Pinned dependency bindings JSON is malformed");
        }
        if (root == null || !root.isArray() || root.isEmpty() || root.size() > MAX_DEPENDENCY_BINDINGS) {
            throw new IllegalArgumentException("Pinned dependency bindings must be a JSON array of 1 to "
                + MAX_DEPENDENCY_BINDINGS + " entries");
        }
        var bindings = new java.util.ArrayList<ParsedDependencyBinding>(root.size());
        var seenBindingIds = new java.util.HashSet<String>(root.size() * 2);
        for (JsonNode entry : root) {
            if (entry == null || !entry.isObject()) {
                throw new IllegalArgumentException("Each dependency binding entry must be a JSON object");
            }
            String bindingId = requiredJsonText(entry, "bindingId", DEPENDENCY_BINDING_ID_PATTERN);
            if (!seenBindingIds.add(bindingId)) {
                throw new IllegalArgumentException("Duplicate dependency bindingId: " + bindingId);
            }
            String slotName = requiredJsonText(entry, "slotName", DEPENDENCY_SLOT_PATTERN);
            String category = requiredJsonText(entry, "category", DEPENDENCY_CATEGORY_PATTERN);
            String tier = requiredJsonText(entry, "tier", "^(MANAGED|BYOD)$");
            String principalRole = requiredJsonText(entry, "principalRole", DEPENDENCY_ROLE_PATTERN);
            String ssmArn = requiredJsonText(entry, "ssmParameterArn", "^arn:.+$");
            String ssmVersion = requiredJsonText(entry, "ssmParameterVersion", "^[1-9][0-9]*$");
            int credentialVersion = requiredJsonInt(entry, "credentialVersion", 1, Integer.MAX_VALUE);
            String endpointMode = requiredJsonText(entry, "endpointMode", "^(POOLED|DIRECT)$");
            int maxPoolSizePerWorker = requiredJsonInt(entry, "maxPoolSizePerWorker", 1, MAX_POOL_SIZE_PER_WORKER);

            PinnedParameter param = parameterRequest(ssmArn, ssmVersion, "dependency-binding", true);
            String expectedSuffix = "/" + slotName + "/" + principalRole + "/v" + credentialVersion;
            if (!param.name().matches("^tpf/deps/[A-Za-z0-9_-]+/[A-Za-z0-9_-]+/[a-z][a-z0-9-]+/[a-z][a-z0-9_]+/v[1-9][0-9]*$")
                || !param.name().endsWith(expectedSuffix)) {
                throw new IllegalArgumentException(
                    "Dependency SSM parameter ARN must stay scoped under /tpf/deps/<stack>/<env>/<slot>/<role>/v<N>");
            }
            if ((workerParameter != null && workerParameter.arn().equals(param.arn()))
                || (appConfigParameter != null && appConfigParameter.arn().equals(param.arn()))
                || (appSecretsParameter != null && appSecretsParameter.arn().equals(param.arn()))) {
                throw new IllegalArgumentException("Dependency binding parameter must be distinct from worker and app parameters");
            }
            bindings.add(new ParsedDependencyBinding(
                bindingId, slotName, category, tier, principalRole, param,
                credentialVersion, endpointMode, maxPoolSizePerWorker));
        }
        return List.copyOf(bindings);
    }

    private List<ParsedDependencyBinding> optionalDependencyBindings(
        ConfigSourceContext context,
        PinnedParameter workerParameter,
        PinnedParameter appConfigParameter,
        PinnedParameter appSecretsParameter) {
        Optional<String> rawJson = value(context, DEPENDENCY_BINDINGS_JSON_PROPERTY).filter(v -> !v.isBlank());
        Optional<String> rawDigest = value(context, DEPENDENCY_BINDINGS_DIGEST_PROPERTY).filter(v -> !v.isBlank());
        if (rawJson.isEmpty() && rawDigest.isEmpty()) {
            return List.of();
        }
        if (rawJson.isEmpty() || rawDigest.isEmpty()) {
            throw new IllegalArgumentException(
                "Both " + DEPENDENCY_BINDINGS_JSON_PROPERTY + " and " + DEPENDENCY_BINDINGS_DIGEST_PROPERTY + " are required");
        }
        return parseDependencyBindings(rawJson.get(), rawDigest.get(), workerParameter, appConfigParameter, appSecretsParameter);
    }

    private Map<String, String> resolveDependencyBindings(List<ParsedDependencyBinding> bindings) {
        var resolvedPayloadsByParamKey = new java.util.LinkedHashMap<String, DependencyCredentialPayload>();
        for (ParsedDependencyBinding binding : bindings) {
            String key = binding.parameter().arn() + ":" + binding.parameter().version();
            if (!resolvedPayloadsByParamKey.containsKey(key)) {
                String rawSecret = resolveDependencyParameter(binding.parameter());
                resolvedPayloadsByParamKey.put(key, parseDependencyCredentialPayload(rawSecret, binding.category()));
            }
        }
        var slotRoleCounts = new java.util.HashMap<String, Integer>();
        for (ParsedDependencyBinding binding : bindings) {
            slotRoleCounts.merge(binding.slotName() + "." + binding.principalRole(), 1, Integer::sum);
        }
        var properties = new java.util.LinkedHashMap<String, String>();
        for (ParsedDependencyBinding binding : bindings) {
            String key = binding.parameter().arn() + ":" + binding.parameter().version();
            DependencyCredentialPayload payload = resolvedPayloadsByParamKey.get(key);
            if (payload.endpointMode() != null && !payload.endpointMode().equals(binding.endpointMode())) {
                throw new IllegalStateException(
                    "Pinned dependency binding endpointMode does not match credential payload");
            }
            int effectiveMaxPool = payload.maxPoolSize() != null
                ? Math.min(binding.maxPoolSizePerWorker(), payload.maxPoolSize())
                : binding.maxPoolSizePerWorker();
            boolean isKnownSpecialized = "postgres".equals(binding.category())
                || "cache.redis".equals(binding.category())
                || "object-storage".equals(binding.category());
            PostgresUriParts pgParts = "postgres".equals(binding.category())
                ? parsePostgresUri(payload.connectionUri(), binding.tier(), binding.endpointMode(), payload)
                : null;
            RedisUriParts redisParts = "cache.redis".equals(binding.category())
                ? parseRedisUri(payload.connectionUri(), binding.tier(), payload)
                : null;
            ObjectStorageParts objectParts = "object-storage".equals(binding.category())
                ? parseObjectStoragePayload(payload)
                : null;
            HttpApiKeyParts httpApiKeyParts = !isKnownSpecialized && payload.hasHttpApiKeyCredentials()
                ? parseHttpApiKeyPayload(payload, binding.tier())
                : null;
            if (!isKnownSpecialized && httpApiKeyParts == null
                && (payload.connectionUri() == null || payload.connectionUri().isBlank())) {
                throw new IllegalStateException(
                    "Pinned dependency credential payload requires connectionUri or both baseUrl and apiKey");
            }

            String bindingPrefix = DEPENDENCY_PREFIX + "bindings." + binding.bindingId() + ".";
            putDependencyProperties(
                properties, bindingPrefix, binding, payload, effectiveMaxPool,
                pgParts, redisParts, objectParts, httpApiKeyParts);

            String slotRoleKey = binding.slotName() + "." + binding.principalRole();
            if (slotRoleCounts.getOrDefault(slotRoleKey, 0) == 1) {
                String slotPrefix = DEPENDENCY_PREFIX + "slots." + slotRoleKey + ".";
                putDependencyProperties(
                    properties, slotPrefix, binding, payload, effectiveMaxPool,
                    pgParts, redisParts, objectParts, httpApiKeyParts);
            }

            if ("persistence.default".equals(binding.bindingId()) && pgParts != null) {
                properties.put("quarkus.datasource.db-kind", "postgresql");
                properties.put("quarkus.datasource.jdbc.url", pgParts.jdbcUrl());
                properties.put("quarkus.datasource.reactive.url", pgParts.reactiveUrl());
                properties.put("quarkus.datasource.jdbc.max-size", Integer.toString(effectiveMaxPool));
                properties.put("quarkus.datasource.reactive.max-size", Integer.toString(effectiveMaxPool));
                properties.put("quarkus.datasource.jdbc.min-size", "0");
                if (pgParts.username() != null && !pgParts.username().isBlank()) {
                    properties.put("quarkus.datasource.username", pgParts.username());
                }
                if (pgParts.password() != null) {
                    properties.put("quarkus.datasource.password", pgParts.password());
                }
            }
            if ("cache.default".equals(binding.bindingId()) && redisParts != null) {
                properties.put("quarkus.redis.hosts", redisParts.clientUri());
                properties.put("quarkus.redis.max-pool-size", Integer.toString(effectiveMaxPool));
            }
        }
        return Map.copyOf(properties);
    }

    private static void putDependencyProperties(
        Map<String, String> target,
        String prefix,
        ParsedDependencyBinding binding,
        DependencyCredentialPayload payload,
        int effectiveMaxPool,
        PostgresUriParts pgParts,
        RedisUriParts redisParts,
        ObjectStorageParts objectParts,
        HttpApiKeyParts httpApiKeyParts) {
        target.put(prefix + "slot", binding.slotName());
        target.put(prefix + "category", binding.category());
        target.put(prefix + "tier", binding.tier());
        target.put(prefix + "role", binding.principalRole());
        target.put(prefix + "credential-version", Integer.toString(binding.credentialVersion()));
        target.put(prefix + "endpoint-mode", binding.endpointMode());
        target.put(prefix + "max-pool-size", Integer.toString(effectiveMaxPool));
        if (payload.connectionUri() != null && !payload.connectionUri().isBlank()) {
            target.put(prefix + "connection-uri", payload.connectionUri());
        }
        if (payload.schema() != null && !payload.schema().isBlank()) {
            target.put(prefix + "schema", payload.schema());
        }
        if (pgParts != null) {
            target.put(prefix + "reactive-url", pgParts.reactiveUrl());
            target.put(prefix + "jdbc-url", pgParts.jdbcUrl());
            if (pgParts.username() != null && !pgParts.username().isBlank()) {
                target.put(prefix + "username", pgParts.username());
            }
            if (pgParts.password() != null) {
                target.put(prefix + "password", pgParts.password());
            }
            if (pgParts.database() != null && !pgParts.database().isBlank()) {
                target.put(prefix + "database", pgParts.database());
            }
        } else if (redisParts != null) {
            target.put(prefix + "host", redisParts.host());
            target.put(prefix + "port", Integer.toString(redisParts.port()));
            target.put(prefix + "tls", Boolean.toString(redisParts.tls()));
            if (redisParts.username() != null && !redisParts.username().isBlank()) {
                target.put(prefix + "username", redisParts.username());
            }
            if (redisParts.password() != null) {
                target.put(prefix + "password", redisParts.password());
            }
            if (redisParts.database() != null && !redisParts.database().isBlank()) {
                target.put(prefix + "database", redisParts.database());
            }
            if (redisParts.restUrl() != null && !redisParts.restUrl().isBlank()) {
                target.put(prefix + "rest-url", redisParts.restUrl());
            }
            if (redisParts.restToken() != null && !redisParts.restToken().isBlank()) {
                target.put(prefix + "rest-token", redisParts.restToken());
            }
        } else if (objectParts != null) {
            target.put(prefix + "endpoint", objectParts.endpoint());
            target.put(prefix + "bucket", objectParts.bucket());
            target.put(prefix + "region", objectParts.region());
            target.put(prefix + "access-key-id", objectParts.accessKeyId());
            target.put(prefix + "secret-access-key", objectParts.secretAccessKey());
            target.put(prefix + "path-style-access", Boolean.toString(objectParts.pathStyleAccess()));
        } else if (httpApiKeyParts != null) {
            target.put(prefix + "base-url", httpApiKeyParts.baseUrl());
            target.put(prefix + "api-key", escapeConfigExpression(httpApiKeyParts.apiKey()));
            if (httpApiKeyParts.headerName() != null) {
                target.put(prefix + "header-name", httpApiKeyParts.headerName());
            }
            if (httpApiKeyParts.authScheme() != null) {
                target.put(prefix + "auth-scheme", httpApiKeyParts.authScheme());
            }
        } else {
            if (payload.username() != null && !payload.username().isBlank()) {
                target.put(prefix + "username", payload.username());
            }
            if (payload.database() != null && !payload.database().isBlank()) {
                target.put(prefix + "database", payload.database());
            }
        }
    }

    private static String escapeConfigExpression(String value) {
        if (value == null || !value.contains("${")) {
            return value;
        }
        return value.replace("\\", "\\\\").replace("${", "\\${");
    }

    private String resolveDependencyParameter(PinnedParameter request) {
        final GetParameterResponse response;
        try {
            response = parameters.apply(request.read());
        } catch (RuntimeException failure) {
            // AWS exceptions may quote parameter values or context; never attach them.
            throw new IllegalStateException("Pinned dependency binding parameter could not be loaded");
        }
        var parameter = response == null ? null : response.parameter();
        if (parameter == null || !request.arn().equals(parameter.arn())
            || !matchesParameterName(request.name(), parameter.name()) || parameter.version() == null
            || request.version() != parameter.version().longValue()
            || parameter.type() != ParameterType.SECURE_STRING || parameter.value() == null
            || parameter.value().isBlank()
            || parameter.value().getBytes(StandardCharsets.UTF_8).length > MAX_SSM_STANDARD_BYTES) {
            throw new IllegalStateException(
                "Pinned dependency binding parameter response has invalid identity, version, type or length");
        }
        return parameter.value();
    }

    static DependencyCredentialPayload parseDependencyCredentialPayload(String rawJson) {
        return parseDependencyCredentialPayload(rawJson, null);
    }

    static DependencyCredentialPayload parseDependencyCredentialPayload(String rawJson, String category) {
        try {
            var mapper = JsonMapper.builder(JsonFactory.builder()
                .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                .build()).build();
            JsonNode node = mapper.readTree(rawJson);
            if (node == null || !node.isObject()) {
                throw new IllegalStateException("Pinned dependency credential payload must be a JSON object");
            }
            String connectionUri = optionalJsonText(node, "connectionUri");
            String baseUrl = optionalJsonRawText(node, "baseUrl");
            String apiKey = optionalJsonRawText(node, "apiKey");
            String headerName = optionalJsonRawText(node, "headerName");
            String authScheme = optionalJsonRawText(node, "authScheme");
            boolean hasConnectionUri = connectionUri != null && !connectionUri.isBlank();
            boolean hasBaseUrl = baseUrl != null && !baseUrl.isBlank();
            boolean hasApiKey = apiKey != null && !apiKey.isBlank();
            if ("postgres".equals(category) || "cache.redis".equals(category)) {
                if (!hasConnectionUri) {
                    throw new IllegalStateException("Pinned dependency credential payload is missing connectionUri");
                }
            } else if (!"object-storage".equals(category)) {
                if (!hasConnectionUri && !(hasBaseUrl && hasApiKey)) {
                    throw new IllegalStateException(
                        "Pinned dependency credential payload requires connectionUri or both baseUrl and apiKey");
                }
            }
            String username = optionalJsonText(node, "username");
            String database = optionalJsonText(node, "database");
            String schema = optionalJsonText(node, "schema");
            String endpointMode = optionalJsonText(node, "endpointMode");
            if (endpointMode != null && !endpointMode.matches("^(POOLED|DIRECT)$")) {
                throw new IllegalStateException("Pinned dependency credential payload has invalid endpointMode");
            }
            Integer maxPoolSize = null;
            JsonNode poolNode = node.get("maxPoolSize");
            if (poolNode != null && !poolNode.isNull()) {
                if (!poolNode.isIntegralNumber() || !poolNode.canConvertToInt()
                    || poolNode.intValue() < 1 || poolNode.intValue() > MAX_POOL_SIZE_PER_WORKER) {
                    throw new IllegalStateException("Pinned dependency credential payload has invalid maxPoolSize");
                }
                maxPoolSize = poolNode.intValue();
            }
            String restUrl = optionalJsonText(node, "restUrl");
            String restToken = optionalJsonText(node, "restToken");
            String endpoint = optionalJsonText(node, "endpoint");
            String bucket = optionalJsonText(node, "bucket");
            String region = optionalJsonText(node, "region");
            String accessKeyId = optionalJsonText(node, "accessKeyId");
            String secretAccessKey = optionalJsonText(node, "secretAccessKey");
            Boolean pathStyleAccess = optionalJsonBoolean(node, "pathStyleAccess");
            return new DependencyCredentialPayload(
                connectionUri, username, database, schema, endpointMode, maxPoolSize,
                restUrl, restToken, endpoint, bucket, region, accessKeyId, secretAccessKey, pathStyleAccess,
                baseUrl, apiKey, headerName, authScheme);
        } catch (IllegalStateException invalid) {
            throw invalid;
        } catch (Exception invalid) {
            // Never attach Jackson exception details that could quote secret URIs/passwords.
            throw new IllegalStateException("Pinned dependency credential payload is not valid JSON");
        }
    }

    static RedisUriParts parseRedisUri(String rawUri, String tier, DependencyCredentialPayload payload) {
        if (rawUri == null || rawUri.isBlank()) {
            throw new IllegalStateException("Pinned dependency credential payload is missing connectionUri");
        }
        final URI parsed;
        try {
            parsed = new URI(rawUri);
        } catch (URISyntaxException invalid) {
            throw new IllegalStateException("Pinned Redis dependency URI is malformed");
        }
        String scheme = parsed.getScheme() == null ? "" : parsed.getScheme().toLowerCase(java.util.Locale.ROOT);
        if (!"rediss".equals(scheme) && !"redis".equals(scheme)) {
            throw new IllegalStateException("Pinned Redis dependency URI must use rediss:// or redis://");
        }
        boolean tls = "rediss".equals(scheme);
        if ("MANAGED".equals(tier) && !tls) {
            throw new IllegalStateException("Managed Redis binding requires TLS (rediss://)");
        }
        String host = parsed.getHost();
        if (host == null || host.isBlank()) {
            throw new IllegalStateException("Pinned Redis dependency URI is missing host");
        }
        int port = parsed.getPort();
        String rawAuthority = parsed.getRawAuthority();
        boolean explicitPort = rawAuthority != null && hasExplicitPort(rawAuthority);
        if (explicitPort && (port < 1 || port > 65535)) {
            throw new IllegalStateException("Pinned Redis dependency URI has invalid port");
        }
        int effectivePort = port > 0 ? port : 6379;
        String username = payload.username();
        String password = null;
        String rawUserInfo = parsed.getRawUserInfo();
        if (rawUserInfo != null && !rawUserInfo.isEmpty()) {
            int sep = rawUserInfo.indexOf(':');
            if (sep >= 0) {
                if (sep > 0) {
                    username = percentDecodeUriComponent(rawUserInfo.substring(0, sep));
                }
                password = percentDecodeUriComponent(rawUserInfo.substring(sep + 1));
            } else {
                password = percentDecodeUriComponent(rawUserInfo);
            }
        }
        String database = payload.database();
        if ((database == null || database.isBlank()) && parsed.getRawPath() != null && parsed.getRawPath().length() > 1) {
            database = percentDecodeUriComponent(parsed.getRawPath().substring(1));
        }
        String restUrl = payload.restUrl();
        if (restUrl != null && !restUrl.isBlank()) {
            final URI parsedRest;
            try {
                parsedRest = new URI(restUrl);
            } catch (URISyntaxException invalid) {
                throw new IllegalStateException("Pinned Redis REST URL is malformed");
            }
            if (!"https".equalsIgnoreCase(parsedRest.getScheme())
                || parsedRest.getHost() == null || parsedRest.getHost().isBlank()
                || parsedRest.getRawUserInfo() != null) {
                throw new IllegalStateException("Pinned Redis REST URL must use https:// with a valid host and no embedded credentials");
            }
        }
        return new RedisUriParts(host, effectivePort, tls, username, password, database, restUrl, payload.restToken());
    }

    static ObjectStorageParts parseObjectStoragePayload(DependencyCredentialPayload payload) {
        if (payload.endpoint() == null || payload.endpoint().isBlank()) {
            throw new IllegalStateException("Pinned object-storage binding is missing endpoint");
        }
        final URI parsedEndpoint;
        try {
            parsedEndpoint = new URI(payload.endpoint());
        } catch (URISyntaxException invalid) {
            throw new IllegalStateException("Pinned object-storage endpoint URI is malformed");
        }
        if (!"https".equalsIgnoreCase(parsedEndpoint.getScheme())
            || parsedEndpoint.getHost() == null || parsedEndpoint.getHost().isBlank()) {
            throw new IllegalStateException("Pinned object-storage endpoint must use https:// with a valid host");
        }
        if (parsedEndpoint.getRawUserInfo() != null) {
            throw new IllegalStateException("Pinned object-storage endpoint must not embed credentials in URI");
        }
        if (payload.bucket() == null
            || payload.bucket().contains("..")
            || !payload.bucket().matches("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")) {
            throw new IllegalStateException("Pinned object-storage binding has invalid bucket name");
        }
        if (payload.region() == null || !payload.region().matches("^[A-Za-z0-9._-]{2,64}$")) {
            throw new IllegalStateException("Pinned object-storage binding has invalid region");
        }
        if (payload.accessKeyId() == null || payload.accessKeyId().isBlank()
            || payload.secretAccessKey() == null || payload.secretAccessKey().isBlank()) {
            throw new IllegalStateException("Pinned object-storage binding requires accessKeyId and secretAccessKey");
        }
        return new ObjectStorageParts(
            payload.endpoint(),
            payload.bucket(),
            payload.region(),
            payload.accessKeyId(),
            payload.secretAccessKey(),
            Boolean.TRUE.equals(payload.pathStyleAccess()));
    }

    static HttpApiKeyParts parseHttpApiKeyPayload(DependencyCredentialPayload payload, String tier) {
        String rawBaseUrl = payload.baseUrl();
        if (rawBaseUrl == null || rawBaseUrl.isBlank()) {
            throw new IllegalStateException("Pinned HTTP API key binding is missing baseUrl");
        }
        if (containsCrLfOrNul(rawBaseUrl)) {
            throw new IllegalStateException("Pinned HTTP API key binding baseUrl contains forbidden control characters");
        }
        String normalizedBaseUrl = rawBaseUrl.strip();
        final URI parsedBaseUrl;
        try {
            parsedBaseUrl = new URI(normalizedBaseUrl);
        } catch (URISyntaxException invalid) {
            throw new IllegalStateException("Pinned HTTP API key binding baseUrl URI is malformed");
        }
        String scheme = parsedBaseUrl.getScheme() == null
            ? "" : parsedBaseUrl.getScheme().toLowerCase(java.util.Locale.ROOT);
        if (!"https".equals(scheme) && !"http".equals(scheme)) {
            throw new IllegalStateException("Pinned HTTP API key binding baseUrl must use https:// or http://");
        }
        if ("MANAGED".equals(tier) && !"https".equals(scheme)) {
            throw new IllegalStateException("Managed HTTP API key binding requires https:// baseUrl");
        }
        String host = parsedBaseUrl.getHost();
        if (host == null || host.isBlank()) {
            throw new IllegalStateException("Pinned HTTP API key binding baseUrl is missing host");
        }
        int port = parsedBaseUrl.getPort();
        String rawAuthority = parsedBaseUrl.getRawAuthority();
        boolean explicitPort = rawAuthority != null && hasExplicitPort(rawAuthority);
        if (explicitPort && (port < 1 || port > 65535)) {
            throw new IllegalStateException("Pinned HTTP API key binding baseUrl has invalid port");
        }
        if (parsedBaseUrl.getRawUserInfo() != null) {
            throw new IllegalStateException("Pinned HTTP API key binding baseUrl must not embed credentials in URI");
        }
        if (parsedBaseUrl.getRawQuery() != null) {
            throw new IllegalStateException("Pinned HTTP API key binding baseUrl must not include a query string");
        }
        if (parsedBaseUrl.getRawFragment() != null) {
            throw new IllegalStateException("Pinned HTTP API key binding baseUrl must not include a fragment");
        }
        String apiKey = payload.apiKey();
        if (apiKey == null || apiKey.isBlank()) {
            throw new IllegalStateException("Pinned HTTP API key binding is missing apiKey");
        }
        if (containsCrLfOrNul(apiKey)) {
            throw new IllegalStateException("Pinned HTTP API key binding apiKey contains forbidden control characters");
        }
        String headerName = null;
        if (payload.headerName() != null && !payload.headerName().isEmpty()) {
            if (containsCrLfOrNul(payload.headerName()) || !payload.headerName().matches(HTTP_HEADER_NAME_PATTERN)) {
                throw new IllegalStateException("Pinned HTTP API key binding has invalid headerName");
            }
            headerName = payload.headerName();
        }
        String authScheme = null;
        if (payload.authScheme() != null && !payload.authScheme().isEmpty()) {
            if (containsCrLfOrNul(payload.authScheme()) || !payload.authScheme().matches(HTTP_AUTH_SCHEME_PATTERN)) {
                throw new IllegalStateException("Pinned HTTP API key binding has invalid authScheme");
            }
            authScheme = payload.authScheme();
        }
        return new HttpApiKeyParts(normalizedBaseUrl, apiKey, headerName, authScheme);
    }

    private static boolean containsCrLfOrNul(String value) {
        return value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0 || value.indexOf('\0') >= 0;
    }

    static PostgresUriParts parsePostgresUri(
        String rawUri, String tier, String endpointMode, DependencyCredentialPayload payload) {
        if (rawUri == null || rawUri.isBlank()) {
            throw new IllegalStateException("Pinned dependency credential payload is missing connectionUri");
        }
        final URI parsed;
        try {
            parsed = new URI(rawUri);
        } catch (URISyntaxException invalid) {
            throw new IllegalStateException("Pinned PostgreSQL dependency URI is malformed");
        }
        String scheme = parsed.getScheme() == null ? "" : parsed.getScheme().toLowerCase(java.util.Locale.ROOT);
        if (!"postgresql".equals(scheme) && !"postgres".equals(scheme)) {
            throw new IllegalStateException("Pinned PostgreSQL dependency URI must use postgresql:// or postgres://");
        }
        String host = parsed.getHost();
        if (host == null || host.isBlank()) {
            throw new IllegalStateException("Pinned PostgreSQL dependency URI is missing host");
        }
        String lowerHost = host.toLowerCase(java.util.Locale.ROOT);
        String normalizedHost = lowerHost.endsWith(".") ? lowerHost.substring(0, lowerHost.length() - 1) : lowerHost;
        if ("MANAGED".equals(tier) && "POOLED".equals(endpointMode)
            && normalizedHost.endsWith(".neon.tech") && !normalizedHost.contains("-pooler.")) {
            throw new IllegalStateException("Managed Neon POOLED binding requires a -pooler endpoint");
        }
        String username = payload.username();
        String password = null;
        String rawUserInfo = parsed.getRawUserInfo();
        if (rawUserInfo != null && !rawUserInfo.isEmpty()) {
            int sep = rawUserInfo.indexOf(':');
            if (sep >= 0) {
                if (sep > 0) {
                    username = percentDecodeUriComponent(rawUserInfo.substring(0, sep));
                }
                password = percentDecodeUriComponent(rawUserInfo.substring(sep + 1));
            } else {
                username = percentDecodeUriComponent(rawUserInfo);
            }
        }
        String rawPath = parsed.getRawPath();
        if (rawPath == null || rawPath.isEmpty() || "/".equals(rawPath)) {
            throw new IllegalStateException("Pinned PostgreSQL dependency URI is missing database path");
        }
        String database = payload.database();
        if (database == null || database.isBlank()) {
            database = percentDecodeUriComponent(rawPath.substring(1));
        }
        int port = parsed.getPort();
        String rawAuthority = parsed.getRawAuthority();
        boolean explicitPort = rawAuthority != null && hasExplicitPort(rawAuthority);
        if (explicitPort && (port < 1 || port > 65535)) {
            throw new IllegalStateException("Pinned PostgreSQL dependency URI has invalid port");
        }
        String hostPart = host.contains(":") && !host.startsWith("[") ? "[" + host + "]" : host;
        String authorityAndPath = hostPart + (port > 0 ? ":" + port : "") + rawPath
            + (parsed.getRawQuery() != null && !parsed.getRawQuery().isEmpty() ? "?" + parsed.getRawQuery() : "");
        return new PostgresUriParts(
            "postgresql://" + authorityAndPath,
            "jdbc:postgresql://" + authorityAndPath,
            username,
            password,
            database);
    }

    private static boolean hasExplicitPort(String rawAuthority) {
        int at = rawAuthority.lastIndexOf('@');
        String hostPort = at >= 0 ? rawAuthority.substring(at + 1) : rawAuthority;
        if (hostPort.startsWith("[")) {
            int close = hostPort.indexOf(']');
            return close >= 0 && close + 1 < hostPort.length() && hostPort.charAt(close + 1) == ':';
        }
        return hostPort.indexOf(':') >= 0;
    }

    static String percentDecodeUriComponent(String raw) {
        if (raw == null || raw.indexOf('%') < 0) {
            return raw;
        }
        var decoded = new StringBuilder(raw.length());
        var pctBytes = new java.io.ByteArrayOutputStream();
        int i = 0;
        while (i < raw.length()) {
            char ch = raw.charAt(i);
            if (ch == '%') {
                pctBytes.reset();
                while (i < raw.length() && raw.charAt(i) == '%') {
                    if (i + 2 >= raw.length()) {
                        throw new IllegalStateException("Malformed percent-encoding in dependency URI");
                    }
                    int hi = Character.digit(raw.charAt(i + 1), 16);
                    int lo = Character.digit(raw.charAt(i + 2), 16);
                    if (hi < 0 || lo < 0) {
                        throw new IllegalStateException("Malformed percent-encoding in dependency URI");
                    }
                    pctBytes.write((hi << 4) | lo);
                    i += 3;
                }
                decoded.append(pctBytes.toString(StandardCharsets.UTF_8));
            } else {
                int literalStart = i;
                while (i < raw.length() && raw.charAt(i) != '%') {
                    i++;
                }
                decoded.append(raw, literalStart, i);
            }
        }
        return decoded.toString();
    }

    static String percentEncodeUriComponent(String value) {
        if (value == null || value.isEmpty()) {
            return "";
        }
        byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
        var encoded = new StringBuilder(utf8.length);
        for (byte rawByte : utf8) {
            int b = rawByte & 0xFF;
            if ((b >= 'A' && b <= 'Z')
                || (b >= 'a' && b <= 'z')
                || (b >= '0' && b <= '9')
                || b == '-' || b == '.' || b == '_' || b == '~') {
                encoded.append((char) b);
            } else {
                encoded.append('%');
                encoded.append(Character.toUpperCase(Character.forDigit((b >>> 4) & 0xF, 16)));
                encoded.append(Character.toUpperCase(Character.forDigit(b & 0xF, 16)));
            }
        }
        return encoded.toString();
    }

    private static String requiredJsonText(JsonNode node, String field, String regex) {
        JsonNode child = node.get(field);
        if (child == null || !child.isString() || !child.stringValue().matches(regex)) {
            throw new IllegalArgumentException("Invalid or missing dependency binding field: " + field);
        }
        return child.stringValue();
    }

    private static String optionalJsonText(JsonNode node, String field) {
        String raw = optionalJsonRawText(node, field);
        return raw == null ? null : raw.trim();
    }

    private static String optionalJsonRawText(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        if (!child.isString()) {
            throw new IllegalStateException("Pinned dependency credential payload field must be a string: " + field);
        }
        return child.stringValue();
    }

    private static Boolean optionalJsonBoolean(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        if (!child.isBoolean()) {
            throw new IllegalStateException("Pinned dependency credential payload field must be a boolean: " + field);
        }
        return child.booleanValue();
    }

    private static int requiredJsonInt(JsonNode node, String field, int min, int max) {
        JsonNode child = node.get(field);
        if (child == null || !child.isIntegralNumber() || !child.canConvertToInt()) {
            throw new IllegalArgumentException("Invalid or missing integer dependency binding field: " + field);
        }
        int val = child.intValue();
        if (val < min || val > max) {
            throw new IllegalArgumentException("Out-of-range dependency binding field: " + field);
        }
        return val;
    }

    static String sha256Digest(byte[] utf8) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(utf8);
            return "sha256:" + HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 unavailable");
        }
    }

    record ParsedDependencyBinding(
        String bindingId,
        String slotName,
        String category,
        String tier,
        String principalRole,
        PinnedParameter parameter,
        int credentialVersion,
        String endpointMode,
        int maxPoolSizePerWorker) {}

    record DependencyCredentialPayload(
        String connectionUri,
        String username,
        String database,
        String schema,
        String endpointMode,
        Integer maxPoolSize,
        String restUrl,
        String restToken,
        String endpoint,
        String bucket,
        String region,
        String accessKeyId,
        String secretAccessKey,
        Boolean pathStyleAccess,
        String baseUrl,
        String apiKey,
        String headerName,
        String authScheme) {
        boolean hasHttpApiKeyCredentials() {
            return baseUrl != null || apiKey != null || headerName != null || authScheme != null;
        }
        @Override public String toString() { return "DependencyCredentialPayload[REDACTED]"; }
    }

    record PostgresUriParts(
        String reactiveUrl,
        String jdbcUrl,
        String username,
        String password,
        String database) {
        @Override public String toString() { return "PostgresUriParts[REDACTED]"; }
    }

    record RedisUriParts(
        String host,
        int port,
        boolean tls,
        String username,
        String password,
        String database,
        String restUrl,
        String restToken) {
        String clientUri() {
            var uri = new StringBuilder(tls ? "rediss://" : "redis://");
            boolean hasUser = username != null && !username.isBlank();
            boolean hasPassword = password != null;
            if (hasUser) {
                uri.append(percentEncodeUriComponent(username));
                if (hasPassword) {
                    uri.append(':').append(percentEncodeUriComponent(password));
                }
                uri.append('@');
            } else if (hasPassword) {
                uri.append(':').append(percentEncodeUriComponent(password)).append('@');
            }
            String hostPart = host.contains(":") && !host.startsWith("[") ? "[" + host + "]" : host;
            uri.append(hostPart).append(':').append(port);
            if (database != null && !database.isBlank()) {
                uri.append('/').append(percentEncodeUriComponent(database));
            }
            return uri.toString();
        }
        @Override public String toString() { return "RedisUriParts[REDACTED]"; }
    }

    record ObjectStorageParts(
        String endpoint,
        String bucket,
        String region,
        String accessKeyId,
        String secretAccessKey,
        boolean pathStyleAccess) {
        @Override public String toString() { return "ObjectStorageParts[REDACTED]"; }
    }

    record HttpApiKeyParts(
        String baseUrl,
        String apiKey,
        String headerName,
        String authScheme) {
        @Override public String toString() { return "HttpApiKeyParts[REDACTED]"; }
    }

    private PinnedParameter parameterRequest(ConfigSourceContext context, String purpose) {
        return parameterRequest(required(context, PREFIX + purpose + "-parameter-arn"),
            required(context, PREFIX + purpose + "-parameter-version"), purpose, true);
    }

    private PinnedParameter optionalParameterRequest(ConfigSourceContext context, String purpose, boolean decrypt) {
        Optional<String> arn = value(context, PREFIX + purpose + "-parameter-arn").filter(v -> !v.isBlank());
        Optional<String> version = value(context, PREFIX + purpose + "-parameter-version").filter(v -> !v.isBlank());
        if (arn.isEmpty() && version.isEmpty()) {
            return null;
        }
        if (arn.isEmpty() || version.isEmpty()) {
            throw new IllegalArgumentException("Both SSM parameter ARN and exact numeric version are required for " + purpose);
        }
        return parameterRequest(arn.get(), version.get(), purpose, decrypt);
    }

    static PinnedParameter parameterRequest(String arn, String versionText, String purpose) {
        return parameterRequest(arn, versionText, purpose, true);
    }

    static PinnedParameter parameterRequest(String arn, String versionText, String purpose, boolean decrypt) {
        if (!arn.matches("arn:(aws|aws-us-gov|aws-cn):ssm:[a-z0-9-]+:[0-9]{12}:parameter/[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)*")
            || !versionText.matches("[1-9][0-9]*")) {
            throw new IllegalArgumentException("A full SSM parameter ARN and exact numeric version are required for " + purpose);
        }
        final long version;
        try {
            version = Long.parseLong(versionText);
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException("Invalid SSM parameter version for " + purpose);
        }
        String name = arn.substring(arn.indexOf(":parameter/") + ":parameter/".length());
        return new PinnedParameter(arn, name, version,
            GetParameterRequest.builder().name(arn + ":" + version).withDecryption(decrypt).build());
    }

    private String resolveAppParameter(PinnedParameter request, ParameterType expectedType) {
        final GetParameterResponse response;
        try {
            response = parameters.apply(request.read());
        } catch (RuntimeException failure) {
            // AWS exceptions may include request context or response bodies; never attach them.
            throw new IllegalStateException("Pinned application parameter could not be loaded");
        }
        var parameter = response == null ? null : response.parameter();
        if (parameter == null || !request.arn().equals(parameter.arn())
            || !matchesParameterName(request.name(), parameter.name()) || parameter.version() == null
            || request.version() != parameter.version().longValue()
            || parameter.type() != expectedType || parameter.value() == null
            || parameter.value().isBlank()
            || parameter.value().getBytes(StandardCharsets.UTF_8).length > MAX_SSM_STANDARD_BYTES) {
            throw new IllegalStateException("Pinned application parameter response has invalid identity, version, type or length");
        }
        return parameter.value();
    }

    static Map<String, String> parseAppParameterBundle(String rawJson, String purpose) {
        try {
            var mapper = JsonMapper.builder(JsonFactory.builder()
                .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                .build()).build();
            var node = mapper.readTree(rawJson);
            if (node == null || !node.isObject()) {
                throw new IllegalStateException("Pinned application " + purpose + " bundle must be a JSON object");
            }
            var parsed = new java.util.LinkedHashMap<String, String>();
            var normalizedSeen = new java.util.HashSet<String>();
            for (var entry : node.properties()) {
                String key = entry.getKey();
                if (parsed.size() >= MAX_APP_BUNDLE_ENTRIES) {
                    throw new IllegalStateException("Pinned application " + purpose + " bundle exceeds maximum entry count");
                }
                if (key == null || !key.matches(APP_KEY_PATTERN) || isReservedAppKey(key)) {
                    throw new IllegalStateException("Pinned application " + purpose + " contains an invalid or reserved key");
                }
                if (entry.getValue() == null || !entry.getValue().isString()) {
                    throw new IllegalStateException("Pinned application " + purpose + " values must be strings");
                }
                if (!normalizedSeen.add(normalizeAppKey(key))) {
                    throw new IllegalStateException("Pinned application " + purpose + " contains colliding key names");
                }
                parsed.put(key, entry.getValue().stringValue());
            }
            return Map.copyOf(parsed);
        } catch (IllegalStateException invalid) {
            throw invalid;
        } catch (Exception invalid) {
            // Never attach exception text that might quote secret JSON payloads.
            throw new IllegalStateException("Pinned application " + purpose + " bundle is not valid JSON");
        }
    }

    static boolean isReservedAppKey(String key) {
        String lower = key.toLowerCase(java.util.Locale.ROOT);
        if ("_handler".equals(lower)) {
            return true;
        }
        String normalized = normalizeAppKey(key);
        for (String prefix : RESERVED_APP_PREFIXES) {
            if (normalized.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }

    static String normalizeAppKey(String key) {
        return key.toLowerCase(java.util.Locale.ROOT).replace('_', '.').replace('-', '.');
    }

    private String resolve(PinnedParameter request) {
        final GetParameterResponse response;
        try {
            response = parameters.apply(request.read());
        } catch (RuntimeException failure) {
            // AWS exceptions may include request context or response bodies; never attach them.
            throw new IllegalStateException("Pinned deployment signing key could not be loaded");
        }
        return verifiedParameter(request, response);
    }

    static String verifiedParameter(PinnedParameter request, GetParameterResponse response) {
        var parameter = response == null ? null : response.parameter();
        if (parameter == null || !request.arn().equals(parameter.arn())
            || !matchesParameterName(request.name(), parameter.name()) || parameter.version() == null
            || request.version() != parameter.version().longValue()
            || parameter.type() != ParameterType.SECURE_STRING || parameter.value() == null
            || parameter.value().isBlank() || parameter.value().length() < 32
            || parameter.value().getBytes(StandardCharsets.UTF_8).length > 4096) {
            throw new IllegalStateException("Pinned SSM signing key response has invalid identity, version, type or length");
        }
        return parameter.value();
    }

    private static boolean matchesParameterName(String arnResourceName, String returnedName) {
        return arnResourceName.equals(returnedName) || ("/" + arnResourceName).equals(returnedName);
    }

    record PinnedParameter(String arn, String name, long version, GetParameterRequest read) {}

    private String resolve(GetSecretValueRequest request) {
        final GetSecretValueResponse response;
        try {
            response = secrets.apply(request);
        } catch (RuntimeException failure) {
            // Provider errors can contain sensitive request/context values; do not attach or log them.
            throw new IllegalStateException("Pinned deployment signing key could not be loaded");
        }
        return verifiedSecret(request, response);
    }

    private static String verifiedSecret(GetSecretValueRequest request, GetSecretValueResponse response) {
        if (response == null || !request.secretId().equals(response.arn())
            || !request.versionId().equals(response.versionId())
            || response.secretString() == null || response.secretString().length() < 32) {
            throw new IllegalStateException("Pinned signing key response has invalid identity, version or length");
        }
        return response.secretString();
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

    private record PinnedSecrets(Map<String, String> values) implements ConfigSource {
        private PinnedSecrets { values = Map.copyOf(values); }
        @Override public Map<String, String> getProperties() { return values; }
        @Override public Set<String> getPropertyNames() { return values.keySet(); }
        @Override public String getValue(String name) { return values.get(name); }
        @Override public String getName() { return "aws-durable-pinned-signing-keys"; }
        @Override public int getOrdinal() { return PINNED_SOURCE_ORDINAL; }
        @Override public String toString() { return getName(); }
    }

    private record DependencyBindingsConfigSource(Map<String, String> values) implements ConfigSource {
        private DependencyBindingsConfigSource { values = Map.copyOf(values); }
        @Override public Map<String, String> getProperties() { return values; }
        @Override public Set<String> getPropertyNames() { return values.keySet(); }
        @Override public String getValue(String name) { return name == null ? null : values.get(name); }
        @Override public String getName() { return "aws-durable-dependency-bindings"; }
        @Override public int getOrdinal() { return DEPENDENCY_BINDINGS_SOURCE_ORDINAL; }
        @Override public String toString() { return getName(); }
    }

    private static final class AppParameterConfigSource implements ConfigSource {
        private final String name;
        private final Map<String, String> values;
        private final Map<String, String> normalized;
        private final int ordinal;

        private AppParameterConfigSource(String name, Map<String, String> values, int ordinal) {
            this.name = Objects.requireNonNull(name);
            var escapedValues = new java.util.LinkedHashMap<String, String>(values.size() * 2);
            var byNormalized = new java.util.HashMap<String, String>(values.size() * 2);
            for (var entry : values.entrySet()) {
                String escaped = escapeConfigExpression(entry.getValue());
                escapedValues.put(entry.getKey(), escaped);
                byNormalized.put(normalizeAppKey(entry.getKey()), escaped);
            }
            this.values = Map.copyOf(escapedValues);
            this.normalized = Map.copyOf(byNormalized);
            this.ordinal = ordinal;
        }

        @Override public Map<String, String> getProperties() { return values; }
        @Override public Set<String> getPropertyNames() { return values.keySet(); }
        @Override public String getValue(String propertyName) {
            if (propertyName == null) return null;
            String exact = values.get(propertyName);
            if (exact != null) return exact;
            return normalized.get(normalizeAppKey(propertyName));
        }
        @Override public String getName() { return name; }
        @Override public int getOrdinal() { return ordinal; }
        @Override public String toString() { return name; }
    }
}
