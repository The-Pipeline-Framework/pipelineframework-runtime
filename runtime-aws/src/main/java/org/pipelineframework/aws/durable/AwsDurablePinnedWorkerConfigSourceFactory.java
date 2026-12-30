package org.pipelineframework.aws.durable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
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
import org.pipelineframework.runtime.aws.query.ReadQueryRequestSignatureVerifier;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueResponse;
import software.amazon.awssdk.services.ssm.SsmClient;
import software.amazon.awssdk.services.ssm.model.GetParameterRequest;
import software.amazon.awssdk.services.ssm.model.GetParameterResponse;
import software.amazon.awssdk.services.ssm.model.ParameterType;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Slim MicroProfile / SmallRye {@link ConfigSourceFactory} shipped inside
 * {@code pipelineframework-runtime-aws} so standard hosted AWS REST worker artifacts
 * automatically resolve pinned worker signing credentials, Console-managed App Config &amp; Secrets
 * ({@code TPF_AWS_DURABLE_APP_{CONFIG,SECRETS}_PARAMETER_{ARN,VERSION}}), and dependency bindings
 * ({@code TPF_DEPENDENCY_BINDINGS_{JSON,S3_URI,S3_VERSION_ID,DIGEST}}) without coordinator dependencies or Lambda Layers.
 *
 * <p>Fails closed at startup with a clear non-secret diagnostic whenever bound parameters are
 * malformed, conflicting, or unreadable, and performs zero AWS network calls in ordinary local or
 * non-pinned builds.
 */
public final class AwsDurablePinnedWorkerConfigSourceFactory implements ConfigSourceFactory {
    static final String PREFIX = "tpf.aws.durable.";
    static final String ORCHESTRATOR = "pipeline.orchestrator.";
    public static final String READ_ONLY_HOST_PROPERTY = "pipeline.host.read-only";
    public static final String READ_QUERY_GUARD_ENABLED_PROPERTY = "pipeline.host.read-query.guard-enabled";
    public static final String QUERY_SIGNING_PARAMETER_ARN_PROPERTY = "tpf.aws.query-signing.parameter-arn";
    public static final String QUERY_SIGNING_PARAMETER_VERSION_PROPERTY = "tpf.aws.query-signing.parameter-version";
    public static final String READ_QUERY_SIGNING_KEY_PROPERTY = "tpf.aws.read-query.signing-key";
    public static final String SNAPSTART_INIT_TYPE_ENV = "AWS_LAMBDA_INITIALIZATION_TYPE";
    public static final String SNAPSTART_INIT_TYPE_VALUE = "snap-start";
    public static final String DEPENDENCY_BINDINGS_JSON_PROPERTY = "tpf.dependency.bindings.json";
    public static final String DEPENDENCY_BINDINGS_S3_URI_PROPERTY = "tpf.dependency.bindings.s3-uri";
    public static final String DEPENDENCY_BINDINGS_S3_VERSION_ID_PROPERTY = "tpf.dependency.bindings.s3-version-id";
    public static final String DEPENDENCY_BINDINGS_DIGEST_PROPERTY = "tpf.dependency.bindings.digest";
    static final String DEPENDENCY_BINDINGS_MANIFEST_SOURCE_NAME = "aws-durable-dependency-bindings-manifest";
    static final int DEPENDENCY_BINDINGS_MANIFEST_SOURCE_ORDINAL = 295;
    static final String DEPENDENCY_PREFIX = "tpf.dependency.";
    static final int PINNED_SOURCE_ORDINAL = 500;
    private static final int DEPENDENCY_BINDINGS_SOURCE_ORDINAL = 290;
    private static final int APP_SECRETS_SOURCE_ORDINAL = 280;
    private static final int APP_CONFIG_SOURCE_ORDINAL = 270;
    private static final int MAX_APP_BUNDLE_ENTRIES = 64;
    private static final int MAX_DEPENDENCY_BINDINGS = 12;
    private static final int MAX_IAM_MANAGED_POLICIES_PER_ROLE = 10;
    private static final int MAX_RESOURCE_ARNS_PER_BINDING = 8;
    private static final int MAX_POOL_SIZE_PER_WORKER = 32;
    private static final int MAX_SSM_STANDARD_BYTES = 4096;
    static final int MAX_DEPENDENCY_BINDINGS_MANIFEST_BYTES = 262_144;
    private static final int MAX_S3_KEY_LENGTH = 1024;
    private static final int MAX_S3_VERSION_ID_LENGTH = 1024;
    private static final String BINDING_MODE_SSM_SECRET_REF = "SSM_SECRET_REF";
    private static final String BINDING_MODE_IAM_GRANT = "IAM_GRANT";
    private static final String APP_KEY_PATTERN = "^[A-Za-z][A-Za-z0-9._-]{0,127}$";
    private static final String DEPENDENCY_BINDING_ID_PATTERN = "^[A-Za-z0-9._-]{1,128}$";
    private static final String DEPENDENCY_SLOT_PATTERN = "^[a-z][a-z0-9-]{1,63}$";
    private static final String DEPENDENCY_CATEGORY_PATTERN = "^[A-Za-z0-9._-]{1,64}$";
    private static final String DEPENDENCY_ROLE_PATTERN = "^[a-z][a-z0-9_]{1,63}$";
    private static final String AWS_REGION_PATTERN = "^[a-z]{2}-[a-z-]+-[0-9]+$";
    private static final String IAM_POLICY_ARN_PATTERN =
        "^arn:(aws|aws-us-gov|aws-cn):iam::[0-9]{12}:policy/tpf/deps/[A-Za-z0-9_-]+/[A-Za-z0-9._-]+/[a-z][a-z0-9-]+/[a-z][a-z0-9_]+(?:-[0-9a-f]{12})?$";
    private static final String RESOURCE_ARN_PATTERN =
        "^arn:(aws|aws-us-gov|aws-cn):[a-z0-9-]+:[a-z0-9-]*:[0-9]{12}:.+$";
    private static final String DYNAMODB_TABLE_NAME_PATTERN = "^[A-Za-z0-9_.-]{3,255}$";
    private static final String DYNAMODB_TABLE_PREFIX_PATTERN = "^[A-Za-z0-9._-]{1,64}$";
    private static final String SHA256_DIGEST_PATTERN = "^sha256:[0-9a-f]{64}$";
    private static final String HTTP_HEADER_NAME_PATTERN = "^[A-Za-z0-9-]{1,64}$";
    private static final String HTTP_AUTH_SCHEME_PATTERN = "^[A-Za-z0-9._-]{1,32}$";
    private static final Set<String> FORBIDDEN_IAM_GRANT_FIELDS = Set.of(
        "connectionuri", "password", "passwd", "apikey", "secretaccesskey",
        "accesskeyid", "resttoken", "token", "secret", "privatekey", "credentials");
    private static final List<java.util.regex.Pattern> IAM_GRANT_SECRET_PATTERNS = List.of(
        java.util.regex.Pattern.compile("(?i)[a-z][a-z0-9+.-]*://[^/?#\\s\"'<>]*@"),
        java.util.regex.Pattern.compile("(AKIA|ASIA|AGPA|AIDA|AROA|AIPA|ANPA|ANVA)[0-9A-Z]{8,}"),
        java.util.regex.Pattern.compile("(?i)BEGIN\\s+[A-Z0-9 ]*PRIVATE\\s+KEY"),
        java.util.regex.Pattern.compile("(?i)\\b(password|passwd|secret|client_secret|access_key|secret_access_key|api_key|apikey)\\s*[=:]"),
        java.util.regex.Pattern.compile("(?i)\\b(Bearer|Basic)\\s+[A-Za-z0-9._~+/=-]{4,}"),
        java.util.regex.Pattern.compile("\\b(napi_|tpf_tok_|sk_live_|sk_test_|whsec_|ghp_|github_pat_|xox[baprs]-|AIza)"));
    private static final Set<String> RESERVED_APP_PREFIXES = Set.of(
        "pipeline.host.", "pipeline.orchestrator.", "tpf.aws.durable.", "tpf.aws.query.signing.",
        "tpf.aws.read.query.", "tpf.dependency.",
        "quarkus.lambda.", "quarkus.http.", "aws.", "lambda.", "java.", "jdk.");

    @FunctionalInterface
    public interface S3ObjectFetcher {
        <T> T fetch(GetObjectRequest request, Function<ResponseInputStream<GetObjectResponse>, T> reader);
    }

    public static S3ObjectFetcher defaultS3ObjectFetcher() {
        return new S3ObjectFetcher() {
            @Override
            public <T> T fetch(GetObjectRequest request, Function<ResponseInputStream<GetObjectResponse>, T> reader) {
                try (var client = S3Client.builder()
                        .httpClientBuilder(UrlConnectionHttpClient.builder())
                        .overrideConfiguration(config -> config.apiCallTimeout(Duration.ofSeconds(15))
                            .apiCallAttemptTimeout(Duration.ofSeconds(5)))
                        .build();
                    var response = client.getObject(request)) {
                    return reader.apply(response);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            }
        };
    }

    public static S3ObjectFetcher s3ObjectFetcher(Function<GetObjectRequest, ResponseInputStream<GetObjectResponse>> s3Objects) {
        Objects.requireNonNull(s3Objects);
        return new S3ObjectFetcher() {
            @Override
            public <T> T fetch(GetObjectRequest request, Function<ResponseInputStream<GetObjectResponse>, T> reader) {
                try (var response = s3Objects.apply(request)) {
                    return reader.apply(response);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            }
        };
    }

    private static S3ObjectFetcher unconfiguredS3ObjectFetcher() {
        return new S3ObjectFetcher() {
            @Override
            public <T> T fetch(GetObjectRequest request, Function<ResponseInputStream<GetObjectResponse>, T> reader) {
                throw new IllegalStateException("S3 reader was not supplied");
            }
        };
    }

    private final Function<GetSecretValueRequest, GetSecretValueResponse> secrets;
    private final Function<GetParameterRequest, GetParameterResponse> parameters;
    private final S3ObjectFetcher s3Objects;

    public AwsDurablePinnedWorkerConfigSourceFactory() {
        this(request -> {
            try (var client = SecretsManagerClient.builder()
                .httpClientBuilder(UrlConnectionHttpClient.builder())
                .overrideConfiguration(config -> config.apiCallTimeout(Duration.ofSeconds(15))
                    .apiCallAttemptTimeout(Duration.ofSeconds(5)))
                .build()) {
                return client.getSecretValue(request);
            }
        }, request -> {
            try (var client = SsmClient.builder()
                .httpClientBuilder(UrlConnectionHttpClient.builder())
                .overrideConfiguration(config -> config.apiCallTimeout(Duration.ofSeconds(15))
                    .apiCallAttemptTimeout(Duration.ofSeconds(5)))
                .build()) {
                return client.getParameter(request);
            }
        }, defaultS3ObjectFetcher());
    }

    public AwsDurablePinnedWorkerConfigSourceFactory(
        Function<GetSecretValueRequest, GetSecretValueResponse> secrets,
        Function<GetParameterRequest, GetParameterResponse> parameters) {
        this(secrets, parameters, unconfiguredS3ObjectFetcher());
    }

    public AwsDurablePinnedWorkerConfigSourceFactory(
        Function<GetSecretValueRequest, GetSecretValueResponse> secrets,
        Function<GetParameterRequest, GetParameterResponse> parameters,
        S3ObjectFetcher s3Objects) {
        this.secrets = Objects.requireNonNull(secrets);
        this.parameters = Objects.requireNonNull(parameters);
        this.s3Objects = Objects.requireNonNull(s3Objects);
    }

    @Override
    public OptionalInt getPriority() {
        return OptionalInt.of(PINNED_SOURCE_ORDINAL);
    }

    @Override
    public Iterable<ConfigSource> getConfigSources(ConfigSourceContext originalContext) {
        if (isReadOnlyHost(originalContext)) {
            return readOnlyHostSettings(originalContext);
        }
        if (value(originalContext, PREFIX + "transition-worker-only").filter("true"::equals).isPresent()) {
            return List.of();
        }
        if (value(originalContext, PREFIX + "pinned-rest-worker").isPresent()) {
            requireEqual(originalContext, PREFIX + "pinned-rest-worker", "true");
            Map<String, String> settings = deploymentSettings(originalContext);
            ConfigSourceContext context = withDeploymentSettings(originalContext, settings);
            return resolvePinnedWorkerSettings(context, settings);
        }
        if (value(originalContext, PREFIX + "deployment-validation").isPresent()) {
            // Handled by coordinator-side AwsDurableDeploymentConfigSourceFactory.
            return List.of();
        }
        if (hasAnyQuerySigningParameter(originalContext)) {
            throw new IllegalArgumentException(
                "AWS query signing parameters require pipeline.host.read-only=true");
        }
        if (hasAnyBoundWorkerAppParameter(originalContext)) {
            throw new IllegalArgumentException(
                "AWS Durable pinned application parameters require tpf.aws.durable.pinned-rest-worker=true");
        }
        return List.of();
    }

    public static boolean isReadOnlyHost(ConfigSourceContext context) {
        Optional<String> raw = value(context, READ_ONLY_HOST_PROPERTY).filter(v -> !v.isBlank());
        if (raw.isEmpty()) {
            return false;
        }
        String normalized = raw.get().trim();
        if ("true".equalsIgnoreCase(normalized)) {
            return true;
        }
        if ("false".equalsIgnoreCase(normalized)) {
            return false;
        }
        throw new IllegalArgumentException("Unsupported boolean value for " + READ_ONLY_HOST_PROPERTY);
    }

    public Iterable<ConfigSource> readOnlyHostSettings(ConfigSourceContext context) {
        for (String flag : List.of(
            PREFIX + "pinned-rest-worker",
            PREFIX + "rest-lifecycle-only",
            PREFIX + "transition-worker-only",
            PREFIX + "http.enabled",
            ORCHESTRATOR + "worker.rest.server-enabled")) {
            if (value(context, flag).filter(v -> !v.isBlank() && !"false".equalsIgnoreCase(v.trim())).isPresent()) {
                throw new IllegalArgumentException(
                    "Read-only host mode cannot be combined with " + flag);
            }
        }
        for (String forbidden : List.of(
            PREFIX + "deployment-validation",
            PREFIX + "configuration",
            PREFIX + "shared-rest-coordination",
            PREFIX + "transition-worker-placement",
            PREFIX + "http.coordinator-function-family",
            PREFIX + "command-effect-table",
            PREFIX + "query-capture-table",
            PREFIX + "shared-circuit-table",
            PREFIX + "signing-source",
            PREFIX + "resume-token-secret-arn",
            PREFIX + "resume-token-secret-version",
            PREFIX + "resume-token-parameter-arn",
            PREFIX + "resume-token-parameter-version",
            PREFIX + "worker-secret-arn",
            PREFIX + "worker-secret-version",
            PREFIX + "worker-parameter-arn",
            PREFIX + "worker-parameter-version",
            ORCHESTRATOR + "resume-token-secret",
            ORCHESTRATOR + "worker.sqs.shared-secret",
            ORCHESTRATOR + "worker.sqs.shared-secret-ref",
            ORCHESTRATOR + "worker.rest.shared-secret",
            ORCHESTRATOR + "worker.rest.shared-secret-ref")) {
            if (value(context, forbidden).filter(v -> !v.isBlank()).isPresent()) {
                throw new IllegalArgumentException("Read-only host mode forbids " + forbidden);
            }
        }
        // Validate optional SSM parameters and dependency binding inputs before performing any AWS call.
        PinnedParameter querySigningParameter = optionalQuerySigningParameter(context);
        PinnedParameter appConfigParameter = optionalParameterRequest(context, "app-config", false);
        PinnedParameter appSecretsParameter = optionalParameterRequest(context, "app-secrets", true);
        PendingDependencyBindings pendingDependencyBindings = prepareDependencyBindings(context);
        if (querySigningParameter != null) {
            if (appConfigParameter != null && querySigningParameter.arn().equals(appConfigParameter.arn())) {
                throw new IllegalArgumentException(
                    "App config parameter must be distinct from query signing parameter");
            }
            if (appSecretsParameter != null && querySigningParameter.arn().equals(appSecretsParameter.arn())) {
                throw new IllegalArgumentException(
                    "App secrets parameter must be distinct from query signing parameter");
            }
        }
        if (appConfigParameter != null && appSecretsParameter != null
            && appConfigParameter.arn().equals(appSecretsParameter.arn())) {
            throw new IllegalArgumentException("App config and app secrets parameters must be distinct");
        }
        LoadedDependencyBindings loadedDependencyBindings = loadAndParseDependencyBindings(
            pendingDependencyBindings, querySigningParameter, appConfigParameter, appSecretsParameter);
        List<ParsedDependencyBinding> dependencyBindings = loadedDependencyBindings.bindings();
        var defaults = new java.util.HashMap<String, String>();
        defaults.put(READ_ONLY_HOST_PROPERTY, "true");
        defaults.put(ORCHESTRATOR + "process-loops-disabled", "true");
        defaults.put(ORCHESTRATOR + "worker.rest.server-enabled", "false");
        if (querySigningParameter != null) {
            defaults.put(READ_QUERY_GUARD_ENABLED_PROPERTY, "true");
            if (isSnapStartInit(context)) {
                // Under AWS Lambda SnapStart, never bake SSM query-signing secret bytes into the
                // snapshot heap. Expose only the validated (arn, version) coordinates so
                // AwsReadQueryRequestGuardFilter resolves the SECURE_STRING lazily post-restore.
                defaults.put(QUERY_SIGNING_PARAMETER_ARN_PROPERTY, querySigningParameter.arn());
                defaults.put(QUERY_SIGNING_PARAMETER_VERSION_PROPERTY, Long.toString(querySigningParameter.version()));
            } else {
                String querySigningKey = resolveQuerySigningParameter(querySigningParameter);
                defaults.put(READ_QUERY_SIGNING_KEY_PROPERTY, escapeConfigExpression(querySigningKey));
            }
        }
        if (value(context, PREFIX + "pinned-rest-worker").filter(v -> !v.isBlank()).isPresent()
            || appConfigParameter != null
            || appSecretsParameter != null
            || !dependencyBindings.isEmpty()
            || value(context, "aws.lambda.function.name").filter(v -> !v.isBlank()).isPresent()
            || value(context, "AWS_LAMBDA_FUNCTION_NAME").filter(v -> !v.isBlank()).isPresent()
            || (System.getenv("AWS_LAMBDA_FUNCTION_NAME") != null
                && !System.getenv("AWS_LAMBDA_FUNCTION_NAME").isBlank())) {
            defaults.put("quarkus.http.host", "0.0.0.0");
        }
        var sources = new java.util.ArrayList<ConfigSource>(4);
        sources.add(new ReadOnlyHostDefaults(defaults));
        Map<String, String> dependencyProperties = dependencyBindings.isEmpty() ? Map.of()
            : resolveDependencyBindings(dependencyBindings, true, loadedDependencyBindings.emittedManifestJson());
        if (!dependencyProperties.isEmpty()) {
            sources.add(new DependencyBindingsConfigSource(dependencyProperties));
        }
        Map<String, String> appConfigEntries = appConfigParameter == null ? Map.of()
            : parseAppParameterBundle(resolveAppParameter(appConfigParameter, ParameterType.STRING, "app-config"), "app-config");
        Map<String, String> appSecretEntries = appSecretsParameter == null ? Map.of()
            : parseAppParameterBundle(resolveAppParameter(appSecretsParameter, ParameterType.SECURE_STRING, "app-secrets"), "app-secrets");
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

    static Map<String, String> deploymentSettings(ConfigSourceContext context) {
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

    static ConfigSourceContext withDeploymentSettings(
        ConfigSourceContext originalContext, Map<String, String> settings) {
        if (settings.isEmpty()) {
            return originalContext;
        }
        return new ConfigSourceContext() {
            @Override public ConfigValue getValue(String name) {
                return settings.containsKey(name)
                    ? ConfigValue.builder().withName(name).withValue(settings.get(name))
                        .withConfigSourceName("aws-durable-deployment-settings")
                        .withConfigSourceOrdinal(PINNED_SOURCE_ORDINAL).build()
                    : originalContext.getValue(name);
            }
            @Override public java.util.Iterator<String> iterateNames() {
                return originalContext.iterateNames();
            }
            @Override public List<String> getProfiles() {
                return originalContext.getProfiles();
            }
            @Override public List<ConfigSource> getConfigSources() {
                return originalContext.getConfigSources();
            }
        };
    }

    private static boolean hasAnyQuerySigningParameter(ConfigSourceContext context) {
        for (String property : List.of(
            QUERY_SIGNING_PARAMETER_ARN_PROPERTY,
            QUERY_SIGNING_PARAMETER_VERSION_PROPERTY)) {
            if (value(context, property).filter(v -> !v.isBlank()).isPresent()) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasAnyBoundWorkerAppParameter(ConfigSourceContext context) {
        for (String property : List.of(
            PREFIX + "app-config-parameter-arn",
            PREFIX + "app-config-parameter-version",
            PREFIX + "app-secrets-parameter-arn",
            PREFIX + "app-secrets-parameter-version",
            DEPENDENCY_BINDINGS_JSON_PROPERTY,
            DEPENDENCY_BINDINGS_S3_URI_PROPERTY,
            DEPENDENCY_BINDINGS_S3_VERSION_ID_PROPERTY,
            DEPENDENCY_BINDINGS_DIGEST_PROPERTY)) {
            if (value(context, property).filter(v -> !v.isBlank()).isPresent()) {
                return true;
            }
        }
        return false;
    }

    public Iterable<ConfigSource> resolvePinnedWorkerSettings(
        ConfigSourceContext context, Map<String, String> settings) {
        requireEqual(context, "pipeline.orchestrator.mode", "SYNC");
        requireEqual(context, "pipeline.orchestrator.process-loops-disabled", "true");
        requireEqual(context, "pipeline.orchestrator.state-provider", "memory");
        requireEqual(context, "pipeline.orchestrator.releases.registry.provider", "memory");
        requireEqual(context, "pipeline.orchestrator.releases.storage.provider", "local");
        rejectConfigured(context, "resume-token-secret-arn", "resume-token-secret-version",
            "resume-token-parameter-arn", "resume-token-parameter-version", "binding-table", "entry-id",
            "shared-circuit-table");
        for (String property : List.of("pipeline.orchestrator.resume-token-secret",
            "pipeline.orchestrator.worker.sqs.shared-secret", "pipeline.orchestrator.worker.sqs.shared-secret-ref",
            "pipeline.orchestrator.releases.storage.s3.bucket")) {
            if (value(context, property).isPresent()) {
                throw new IllegalArgumentException("Pinned worker must not also configure " + property);
            }
        }
        for (String property : List.of(QUERY_SIGNING_PARAMETER_ARN_PROPERTY, QUERY_SIGNING_PARAMETER_VERSION_PROPERTY)) {
            if (value(context, property).filter(v -> !v.isBlank()).isPresent()) {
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
        // Validate all SSM/Secrets/S3 inputs before performing any network call.
        PinnedParameter workerParameter = useParameter ? parameterRequest(context, "worker") : null;
        GetSecretValueRequest workerSecret = useParameter ? null : request(context, "worker");
        PinnedParameter appConfigParameter = optionalParameterRequest(context, "app-config", false);
        PinnedParameter appSecretsParameter = optionalParameterRequest(context, "app-secrets", true);
        PendingDependencyBindings pendingDependencyBindings = prepareDependencyBindings(context);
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
        LoadedDependencyBindings loadedDependencyBindings = loadAndParseDependencyBindings(
            pendingDependencyBindings, workerParameter, appConfigParameter, appSecretsParameter);
        List<ParsedDependencyBinding> dependencyBindings = loadedDependencyBindings.bindings();
        resolved.put(PREFIX + "worker-signing-key", workerParameter != null
            ? resolve(workerParameter) : resolve(workerSecret));
        // Pinned REST workers serve AWS Lambda Function URL traffic whose Host header is
        // *.lambda-url.<region>.on.aws. Quarkus 4 enables strict loopback-only Host validation
        // whenever quarkus.http.host=127.0.0.1 is inherited from app defaults, silently rejecting
        // real Function URL probes with HTTP 400. Force 0.0.0.0 inside the virtual HTTP bridge.
        resolved.put(READ_ONLY_HOST_PROPERTY, "false");
        resolved.put("quarkus.http.host", "0.0.0.0");
        var sources = new java.util.ArrayList<ConfigSource>(4);
        sources.add(new PinnedSecrets(resolved));
        Map<String, String> dependencyProperties = dependencyBindings.isEmpty() ? Map.of()
            : resolveDependencyBindings(dependencyBindings, false, loadedDependencyBindings.emittedManifestJson());
        if (!dependencyProperties.isEmpty()) {
            sources.add(new DependencyBindingsConfigSource(dependencyProperties));
        }
        Map<String, String> appConfigEntries = appConfigParameter == null ? Map.of()
            : parseAppParameterBundle(resolveAppParameter(appConfigParameter, ParameterType.STRING, "app-config"), "app-config");
        Map<String, String> appSecretEntries = appSecretsParameter == null ? Map.of()
            : parseAppParameterBundle(resolveAppParameter(appSecretsParameter, ParameterType.SECURE_STRING, "app-secrets"), "app-secrets");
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

    static Map<String, String> storeSettings(ConfigSourceContext context, String binding, String prefix) {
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

    static GetSecretValueRequest request(ConfigSourceContext context, String purpose) {
        String arn = required(context, PREFIX + purpose + "-secret-arn");
        String version = required(context, PREFIX + purpose + "-secret-version");
        return secretRequest(arn, version, purpose);
    }

    static GetSecretValueRequest secretRequest(String arn, String version, String purpose) {
        if (!arn.matches("arn:[a-z-]+:secretsmanager:[a-z0-9-]+:[0-9]{12}:secret:[A-Za-z0-9/_+=.@-]+-[A-Za-z0-9]{6}")
            || !version.matches("[A-Za-z0-9-]{32,64}")) {
            throw new IllegalArgumentException("A full Secrets Manager ARN and immutable version are required for " + purpose);
        }
        return GetSecretValueRequest.builder().secretId(arn).versionId(version).build();
    }

    private static void rejectConfigured(ConfigSourceContext context, String... suffixes) {
        for (String suffix : suffixes) {
            if (value(context, PREFIX + suffix).isPresent()) {
                throw new IllegalArgumentException("Mixed AWS Durable signing sources are not allowed");
            }
        }
    }

    public static List<ParsedDependencyBinding> parseDependencyBindings(
        String rawJson,
        String rawDigest,
        PinnedParameter workerParameter,
        PinnedParameter appConfigParameter,
        PinnedParameter appSecretsParameter) {
        return parseDependencyBindings(
            rawJson, rawDigest, workerParameter, appConfigParameter, appSecretsParameter, MAX_SSM_STANDARD_BYTES);
    }

    static List<ParsedDependencyBinding> parseDependencyBindings(
        String rawJson,
        String rawDigest,
        PinnedParameter workerParameter,
        PinnedParameter appConfigParameter,
        PinnedParameter appSecretsParameter,
        int maxBytes) {
        byte[] utf8 = rawJson.getBytes(StandardCharsets.UTF_8);
        if (utf8.length == 0 || utf8.length > maxBytes) {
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
        var distinctIamPolicyArns = new java.util.HashSet<String>();
        for (JsonNode entry : root) {
            if (entry == null || !entry.isObject()) {
                throw new IllegalArgumentException("Each dependency binding entry must be a JSON object");
            }
            String bindingMode = entry.has("bindingMode")
                ? requiredJsonText(entry, "bindingMode", "^(SSM_SECRET_REF|IAM_GRANT)$")
                : BINDING_MODE_SSM_SECRET_REF;
            String bindingId = requiredJsonText(entry, "bindingId", DEPENDENCY_BINDING_ID_PATTERN);
            if (!seenBindingIds.add(bindingId)) {
                throw new IllegalArgumentException("Duplicate dependency bindingId: " + bindingId);
            }
            String slotName = requiredJsonText(entry, "slotName", DEPENDENCY_SLOT_PATTERN);
            String category = requiredJsonText(entry, "category", DEPENDENCY_CATEGORY_PATTERN);
            String tier = requiredJsonText(entry, "tier", "^(MANAGED|BYOD)$");
            String principalRole = requiredJsonText(entry, "principalRole", DEPENDENCY_ROLE_PATTERN);
            int credentialVersion = requiredJsonInt(entry, "credentialVersion", 1, Integer.MAX_VALUE);

            if (BINDING_MODE_IAM_GRANT.equals(bindingMode)) {
                if (entry.has("ssmParameterArn") || entry.has("ssmParameterVersion")) {
                    throw new IllegalArgumentException(
                        "IAM_GRANT dependency binding must not specify ssmParameterArn or ssmParameterVersion");
                }
                assertNoCredentialsInIamGrantEntry(entry);
                String iamPolicyArn = requiredJsonText(entry, "iamPolicyArn", IAM_POLICY_ARN_PATTERN);
                validateIamPolicyArnScope(iamPolicyArn, slotName, principalRole);
                distinctIamPolicyArns.add(iamPolicyArn);
                if (distinctIamPolicyArns.size() > MAX_IAM_MANAGED_POLICIES_PER_ROLE) {
                    throw new IllegalArgumentException(
                        "Pinned dependency bindings exceed maximum of "
                            + MAX_IAM_MANAGED_POLICIES_PER_ROLE + " distinct IAM managed policies");
                }
                String region = requiredJsonText(entry, "region", AWS_REGION_PATTERN);
                List<String> resourceArns = requiredResourceArns(entry);
                String tableName = "dynamodb".equals(category)
                    ? requiredJsonText(entry, "tableName", DYNAMODB_TABLE_NAME_PATTERN)
                    : optionalJsonMatchingText(entry, "tableName", DYNAMODB_TABLE_NAME_PATTERN);
                String tablePrefix = optionalJsonMatchingText(entry, "tablePrefix", DYNAMODB_TABLE_PREFIX_PATTERN);
                bindings.add(new ParsedDependencyBinding(
                    bindingId, BINDING_MODE_IAM_GRANT, slotName, category, tier, principalRole,
                    null, credentialVersion, null, 0,
                    iamPolicyArn, region, resourceArns, tableName, tablePrefix));
                continue;
            }

            if (entry.has("iamPolicyArn")) {
                throw new IllegalArgumentException(
                    "SSM_SECRET_REF dependency binding must not specify iamPolicyArn");
            }
            String ssmArn = requiredJsonText(entry, "ssmParameterArn", "^arn:.+$");
            String ssmVersion = requiredJsonText(entry, "ssmParameterVersion", "^[1-9][0-9]*$");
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
                bindingId, BINDING_MODE_SSM_SECRET_REF, slotName, category, tier, principalRole, param,
                credentialVersion, endpointMode, maxPoolSizePerWorker,
                null, null, List.of(), null, null));
        }
        return List.copyOf(bindings);
    }

    public record S3ManifestLocation(String bucket, String key, String versionId, String uri) {}

    private record PendingDependencyBindings(
        String inlineJson,
        S3ManifestLocation s3Location,
        String preloadedManifestJson,
        String digest) {
        static final PendingDependencyBindings NONE = new PendingDependencyBindings(null, null, null, null);
    }

    private record LoadedDependencyBindings(
        List<ParsedDependencyBinding> bindings,
        String emittedManifestJson) {
        static final LoadedDependencyBindings NONE = new LoadedDependencyBindings(List.of(), null);
    }

    public static S3ManifestLocation parseDependencyBindingsS3Uri(String rawUri, String rawVersionId) {
        if (rawUri == null || rawUri.isBlank()) {
            throw new IllegalArgumentException(
                "Pinned dependency bindings S3 URI must be a valid s3://<bucket>/<key> URI");
        }
        if (containsControlChars(rawUri)
            || rawUri.indexOf('?') >= 0
            || rawUri.indexOf('#') >= 0
            || rawUri.indexOf('\\') >= 0) {
            throw new IllegalArgumentException(
                "Pinned dependency bindings S3 URI contains forbidden characters");
        }
        for (int i = 0; i < rawUri.length(); i++) {
            if (Character.isWhitespace(rawUri.charAt(i))) {
                throw new IllegalArgumentException(
                    "Pinned dependency bindings S3 URI must not contain whitespace");
            }
        }
        if (!rawUri.startsWith("s3://")) {
            throw new IllegalArgumentException(
                "Pinned dependency bindings S3 URI must use the s3:// scheme");
        }
        String remainder = rawUri.substring("s3://".length());
        int slash = remainder.indexOf('/');
        if (slash <= 0 || slash == remainder.length() - 1) {
            throw new IllegalArgumentException(
                "Pinned dependency bindings S3 URI must include non-empty bucket and object key");
        }
        String bucket = remainder.substring(0, slash);
        String key = remainder.substring(slash + 1);
        if (bucket.contains("..") || !bucket.matches("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")) {
            throw new IllegalArgumentException(
                "Pinned dependency bindings S3 URI has an invalid bucket name");
        }
        if (key.isEmpty() || key.length() > MAX_S3_KEY_LENGTH
            || key.startsWith("/") || key.endsWith("/")
            || key.contains("//") || key.contains("..")) {
            throw new IllegalArgumentException(
                "Pinned dependency bindings S3 URI has an invalid object key");
        }
        String lowerKey = key.toLowerCase(java.util.Locale.ROOT);
        if (lowerKey.contains("%2e") || lowerKey.contains("%2f")
            || lowerKey.contains("%5c") || lowerKey.contains("%00")) {
            throw new IllegalArgumentException(
                "Pinned dependency bindings S3 URI key must not contain encoded traversal or delimiter sequences");
        }
        for (String segment : key.split("/", -1)) {
            if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
                throw new IllegalArgumentException(
                    "Pinned dependency bindings S3 URI key must not contain relative path segments");
            }
        }
        if (rawVersionId == null || rawVersionId.isBlank()
            || rawVersionId.length() > MAX_S3_VERSION_ID_LENGTH
            || containsControlChars(rawVersionId)
            || !rawVersionId.equals(rawVersionId.trim())
            || "null".equalsIgnoreCase(rawVersionId)) {
            throw new IllegalArgumentException(
                "Pinned dependency bindings S3 manifest requires a non-blank immutable S3 VersionId");
        }
        return new S3ManifestLocation(bucket, key, rawVersionId, rawUri);
    }

    static String fetchAndVerifyDependencyBindingsManifest(
        S3ManifestLocation location,
        String rawDigest,
        S3ObjectFetcher fetcher) {
        if (rawDigest == null || !rawDigest.matches(SHA256_DIGEST_PATTERN)) {
            throw new IllegalArgumentException("Pinned dependency bindings digest must match ^sha256:[0-9a-f]{64}$");
        }
        GetObjectRequest request = GetObjectRequest.builder()
            .bucket(location.bucket())
            .key(location.key())
            .versionId(location.versionId())
            .build();
        byte[] bytes = fetcher.fetch(request, response -> {
            if (response == null || response.response() == null) {
                throw new IllegalStateException("Pinned dependency bindings S3 manifest could not be loaded");
            }
            if (!location.versionId().equals(response.response().versionId())) {
                throw new IllegalStateException(
                    "Pinned dependency bindings S3 manifest version differs from pinned version");
            }
            Long contentLength = response.response().contentLength();
            if (contentLength != null && contentLength > MAX_DEPENDENCY_BINDINGS_MANIFEST_BYTES) {
                throw new IllegalStateException("Pinned dependency bindings S3 manifest exceeds 256 KiB");
            }
            try {
                byte[] read = response.readNBytes(MAX_DEPENDENCY_BINDINGS_MANIFEST_BYTES + 1);
                if (read.length == 0 || read.length > MAX_DEPENDENCY_BINDINGS_MANIFEST_BYTES) {
                    throw new IllegalStateException(
                        "Pinned dependency bindings S3 manifest exceeds allowed byte bounds");
                }
                return read;
            } catch (IOException failure) {
                throw new IllegalStateException("Pinned dependency bindings S3 manifest could not be loaded");
            }
        });
        String computed = sha256Digest(bytes);
        if (!MessageDigest.isEqual(computed.getBytes(StandardCharsets.UTF_8), rawDigest.getBytes(StandardCharsets.UTF_8))) {
            throw new IllegalArgumentException("Pinned dependency bindings digest does not match S3 manifest payload");
        }
        try {
            return StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(bytes))
                .toString();
        } catch (CharacterCodingException invalidUtf8) {
            throw new IllegalArgumentException("Pinned dependency bindings S3 manifest is not valid UTF-8");
        }
    }

    private PendingDependencyBindings prepareDependencyBindings(ConfigSourceContext context) {
        Optional<String> rawJson = userDependencyBindingsJson(context);
        Optional<String> rawS3Uri = value(context, DEPENDENCY_BINDINGS_S3_URI_PROPERTY).filter(v -> !v.isBlank());
        Optional<String> rawS3VersionId = value(context, DEPENDENCY_BINDINGS_S3_VERSION_ID_PROPERTY).filter(v -> !v.isBlank());
        Optional<String> rawDigest = value(context, DEPENDENCY_BINDINGS_DIGEST_PROPERTY).filter(v -> !v.isBlank());

        if (rawJson.isPresent() && (rawS3Uri.isPresent() || rawS3VersionId.isPresent())) {
            throw new IllegalArgumentException(
                DEPENDENCY_BINDINGS_JSON_PROPERTY + " and " + DEPENDENCY_BINDINGS_S3_URI_PROPERTY
                    + " are mutually exclusive");
        }
        if (rawS3VersionId.isPresent() && rawS3Uri.isEmpty()) {
            throw new IllegalArgumentException(
                DEPENDENCY_BINDINGS_S3_VERSION_ID_PROPERTY + " requires " + DEPENDENCY_BINDINGS_S3_URI_PROPERTY);
        }
        if (rawS3Uri.isPresent()) {
            if (rawS3VersionId.isEmpty() || rawDigest.isEmpty()) {
                throw new IllegalArgumentException(
                    "Both " + DEPENDENCY_BINDINGS_S3_VERSION_ID_PROPERTY + " and "
                        + DEPENDENCY_BINDINGS_DIGEST_PROPERTY + " are required with "
                        + DEPENDENCY_BINDINGS_S3_URI_PROPERTY);
            }
            if (!rawDigest.get().matches(SHA256_DIGEST_PATTERN)) {
                throw new IllegalArgumentException("Pinned dependency bindings digest must match ^sha256:[0-9a-f]{64}$");
            }
            S3ManifestLocation location = parseDependencyBindingsS3Uri(rawS3Uri.get(), rawS3VersionId.get());
            String preloaded = findPreloadedManifest(context, location, rawDigest.get()).orElse(null);
            return new PendingDependencyBindings(null, location, preloaded, rawDigest.get());
        }
        if (rawJson.isEmpty() && rawDigest.isEmpty()) {
            return PendingDependencyBindings.NONE;
        }
        if (rawJson.isEmpty() || rawDigest.isEmpty()) {
            throw new IllegalArgumentException(
                "Both " + DEPENDENCY_BINDINGS_JSON_PROPERTY + " and " + DEPENDENCY_BINDINGS_DIGEST_PROPERTY + " are required");
        }
        return new PendingDependencyBindings(rawJson.get(), null, null, rawDigest.get());
    }

    private LoadedDependencyBindings loadAndParseDependencyBindings(
        PendingDependencyBindings pending,
        PinnedParameter workerParameter,
        PinnedParameter appConfigParameter,
        PinnedParameter appSecretsParameter) {
        if (pending.inlineJson() != null) {
            return new LoadedDependencyBindings(
                parseDependencyBindings(
                    pending.inlineJson(), pending.digest(),
                    workerParameter, appConfigParameter, appSecretsParameter, MAX_SSM_STANDARD_BYTES),
                null);
        }
        if (pending.s3Location() != null) {
            final String canonicalJson;
            if (pending.preloadedManifestJson() != null) {
                canonicalJson = pending.preloadedManifestJson();
            } else {
                try {
                    canonicalJson = fetchAndVerifyDependencyBindingsManifest(
                        pending.s3Location(), pending.digest(), s3Objects);
                } catch (IllegalArgumentException | IllegalStateException failure) {
                    throw failure;
                } catch (RuntimeException failure) {
                    // Provider exceptions can include request context or bucket details; never attach them.
                    throw new IllegalStateException("Pinned dependency bindings S3 manifest could not be loaded");
                }
            }
            List<ParsedDependencyBinding> bindings = parseDependencyBindings(
                canonicalJson, pending.digest(),
                workerParameter, appConfigParameter, appSecretsParameter, MAX_DEPENDENCY_BINDINGS_MANIFEST_BYTES);
            return new LoadedDependencyBindings(bindings, canonicalJson);
        }
        return LoadedDependencyBindings.NONE;
    }

    private static Optional<String> userDependencyBindingsJson(ConfigSourceContext context) {
        ConfigValue resolved = context.getValue(DEPENDENCY_BINDINGS_JSON_PROPERTY);
        if (resolved != null
            && resolved.getValue() != null
            && !resolved.getValue().isBlank()
            && !DEPENDENCY_BINDINGS_MANIFEST_SOURCE_NAME.equals(resolved.getConfigSourceName())) {
            return Optional.of(resolved.getValue());
        }
        List<ConfigSource> sources = context.getConfigSources();
        if (sources != null) {
            for (ConfigSource source : sources) {
                if (source == null
                    || source instanceof DependencyBindingsManifestConfigSource
                    || DEPENDENCY_BINDINGS_MANIFEST_SOURCE_NAME.equals(source.getName())) {
                    continue;
                }
                String value = source.getValue(DEPENDENCY_BINDINGS_JSON_PROPERTY);
                if (value != null && !value.isBlank()) {
                    return Optional.of(value);
                }
            }
        }
        return Optional.empty();
    }

    private static Optional<String> findPreloadedManifest(
        ConfigSourceContext context,
        S3ManifestLocation location,
        String digest) {
        List<ConfigSource> sources = context.getConfigSources();
        if (sources == null) {
            return Optional.empty();
        }
        for (ConfigSource source : sources) {
            if (source instanceof DependencyBindingsManifestConfigSource preloaded
                && preloaded.matches(location.uri(), location.versionId(), digest)) {
                return Optional.of(preloaded.verifiedCanonicalJson());
            }
        }
        return Optional.empty();
    }

    private Map<String, String> resolveDependencyBindings(
        List<ParsedDependencyBinding> bindings,
        boolean readOnlyHost,
        String emittedManifestJson) {
        var resolvedPayloadsByParamKey = new java.util.LinkedHashMap<String, DependencyCredentialPayload>();
        for (ParsedDependencyBinding binding : bindings) {
            if (!BINDING_MODE_SSM_SECRET_REF.equals(binding.bindingMode())) {
                continue;
            }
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
        if (emittedManifestJson != null) {
            properties.put(DEPENDENCY_BINDINGS_JSON_PROPERTY, escapeConfigExpression(emittedManifestJson));
        }
        var dynamoIamBindings = new java.util.ArrayList<ParsedDependencyBinding>();
        boolean defaultDatasourceHydrated = false;
        PostgresUriParts queryDefaultPg = null;
        int queryDefaultMaxPool = 0;
        int postgresBindingCount = 0;
        PostgresUriParts solePg = null;
        int solePgMaxPool = 0;
        int writablePostgresBindingCount = 0;
        PostgresUriParts soleWritablePg = null;
        int soleWritablePgMaxPool = 0;
        for (ParsedDependencyBinding binding : bindings) {
            String bindingPrefix = DEPENDENCY_PREFIX + "bindings." + binding.bindingId() + ".";
            String slotRoleKey = binding.slotName() + "." + binding.principalRole();
            if (BINDING_MODE_IAM_GRANT.equals(binding.bindingMode())) {
                putIamGrantProperties(properties, bindingPrefix, binding);
                if (slotRoleCounts.getOrDefault(slotRoleKey, 0) == 1) {
                    String slotPrefix = DEPENDENCY_PREFIX + "slots." + slotRoleKey + ".";
                    putIamGrantProperties(properties, slotPrefix, binding);
                }
                if ("dynamodb".equals(binding.category())) {
                    dynamoIamBindings.add(binding);
                }
                continue;
            }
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

            putDependencyProperties(
                properties, bindingPrefix, binding, payload, effectiveMaxPool,
                pgParts, redisParts, objectParts, httpApiKeyParts);

            if (slotRoleCounts.getOrDefault(slotRoleKey, 0) == 1) {
                String slotPrefix = DEPENDENCY_PREFIX + "slots." + slotRoleKey + ".";
                putDependencyProperties(
                    properties, slotPrefix, binding, payload, effectiveMaxPool,
                    pgParts, redisParts, objectParts, httpApiKeyParts);
            }

            if (pgParts != null) {
                postgresBindingCount++;
                solePg = pgParts;
                solePgMaxPool = effectiveMaxPool;
                if (isWritablePostgresRole(binding.principalRole())) {
                    writablePostgresBindingCount++;
                    soleWritablePg = pgParts;
                    soleWritablePgMaxPool = effectiveMaxPool;
                }
                if ("persistence.default".equals(binding.bindingId())) {
                    putQuarkusPostgresDatasourceProperties(properties, pgParts, effectiveMaxPool);
                    defaultDatasourceHydrated = true;
                } else if ("query.default".equals(binding.bindingId())) {
                    queryDefaultPg = pgParts;
                    queryDefaultMaxPool = effectiveMaxPool;
                }
            }
            if ("cache.default".equals(binding.bindingId()) && redisParts != null) {
                properties.put("quarkus.redis.hosts", redisParts.clientUri());
                properties.put("quarkus.redis.max-pool-size", Integer.toString(effectiveMaxPool));
            }
        }
        if (!defaultDatasourceHydrated) {
            if (readOnlyHost) {
                if (queryDefaultPg != null) {
                    putQuarkusPostgresDatasourceProperties(properties, queryDefaultPg, queryDefaultMaxPool);
                } else if (postgresBindingCount == 1 && solePg != null) {
                    putQuarkusPostgresDatasourceProperties(properties, solePg, solePgMaxPool);
                }
            } else if (writablePostgresBindingCount == 1 && soleWritablePg != null) {
                putQuarkusPostgresDatasourceProperties(properties, soleWritablePg, soleWritablePgMaxPool);
            }
        }
        hydrateDynamoDbIamGrantProperties(properties, dynamoIamBindings);
        return Map.copyOf(properties);
    }

    private static boolean isWritablePostgresRole(String principalRole) {
        return "app_rw".equals(principalRole) || "persistence_runtime".equals(principalRole);
    }

    private static void putQuarkusPostgresDatasourceProperties(
        Map<String, String> properties,
        PostgresUriParts pgParts,
        int effectiveMaxPool) {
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

    private static void putIamGrantProperties(
        Map<String, String> target,
        String prefix,
        ParsedDependencyBinding binding) {
        target.put(prefix + "binding-mode", BINDING_MODE_IAM_GRANT);
        target.put(prefix + "slot", binding.slotName());
        target.put(prefix + "category", binding.category());
        target.put(prefix + "tier", binding.tier());
        target.put(prefix + "role", binding.principalRole());
        target.put(prefix + "credential-version", Integer.toString(binding.credentialVersion()));
        target.put(prefix + "region", binding.region());
        target.put(prefix + "iam-policy-arn", binding.iamPolicyArn());
        target.put(prefix + "resource-arns", String.join(",", binding.resourceArns()));
        if (binding.tableName() != null) {
            target.put(prefix + "table", binding.tableName());
        }
        if (binding.tablePrefix() != null) {
            target.put(prefix + "table-prefix", binding.tablePrefix());
        }
    }

    private static void hydrateDynamoDbIamGrantProperties(
        Map<String, String> properties,
        List<ParsedDependencyBinding> dynamoIamBindings) {
        if (dynamoIamBindings.isEmpty()) {
            return;
        }
        ParsedDependencyBinding defaultBinding = null;
        for (ParsedDependencyBinding binding : dynamoIamBindings) {
            if ("persistence.default".equals(binding.bindingId())) {
                defaultBinding = binding;
                break;
            }
        }
        if (defaultBinding != null) {
            properties.put("persistence.dynamodb.table", defaultBinding.tableName());
            if (defaultBinding.tablePrefix() != null) {
                properties.put("persistence.dynamodb.table-prefix", defaultBinding.tablePrefix());
            }
            properties.put("quarkus.dynamodb.aws.region", defaultBinding.region());
            return;
        }
        var distinctTables = new java.util.HashSet<String>();
        var distinctPrefixes = new java.util.HashSet<Optional<String>>();
        var distinctRegions = new java.util.HashSet<String>();
        for (ParsedDependencyBinding binding : dynamoIamBindings) {
            distinctTables.add(binding.tableName());
            distinctPrefixes.add(Optional.ofNullable(binding.tablePrefix()));
            distinctRegions.add(binding.region());
        }
        if (distinctTables.size() == 1) {
            properties.put("persistence.dynamodb.table", dynamoIamBindings.getFirst().tableName());
            if (distinctPrefixes.size() == 1) {
                distinctPrefixes.iterator().next().ifPresent(prefix ->
                    properties.put("persistence.dynamodb.table-prefix", prefix));
            }
        }
        if (distinctRegions.size() == 1) {
            properties.put("quarkus.dynamodb.aws.region", dynamoIamBindings.getFirst().region());
        }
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

    static String escapeConfigExpression(String value) {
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

    public static DependencyCredentialPayload parseDependencyCredentialPayload(String rawJson) {
        return parseDependencyCredentialPayload(rawJson, null);
    }

    public static DependencyCredentialPayload parseDependencyCredentialPayload(String rawJson, String category) {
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

    public static RedisUriParts parseRedisUri(String rawUri, String tier, DependencyCredentialPayload payload) {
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

    public static ObjectStorageParts parseObjectStoragePayload(DependencyCredentialPayload payload) {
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

    public static HttpApiKeyParts parseHttpApiKeyPayload(DependencyCredentialPayload payload, String tier) {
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

    public static PostgresUriParts parsePostgresUri(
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

    public static String percentDecodeUriComponent(String raw) {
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

    public static String percentEncodeUriComponent(String value) {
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

    private static void validateIamPolicyArnScope(String iamPolicyArn, String slotName, String principalRole) {
        if (iamPolicyArn.contains("..")) {
            throw new IllegalArgumentException("IAM_GRANT iamPolicyArn must not contain path traversal");
        }
        String[] segments = iamPolicyArn.split("/");
        if (segments.length != 7 || !slotName.equals(segments[5])) {
            throw new IllegalArgumentException(
                "IAM_GRANT iamPolicyArn must match /tpf/deps/<stack>/<env>/<slotName>/<principalRole>[-<12hex>]");
        }
        String roleSegment = segments[6];
        boolean exactRole = principalRole.equals(roleSegment);
        boolean hashedRole = roleSegment.startsWith(principalRole + "-")
            && roleSegment.substring(principalRole.length() + 1).matches("^[0-9a-f]{12}$");
        if (!exactRole && !hashedRole) {
            throw new IllegalArgumentException(
                "IAM_GRANT iamPolicyArn must match /tpf/deps/<stack>/<env>/<slotName>/<principalRole>[-<12hex>]");
        }
    }

    private static List<String> requiredResourceArns(JsonNode entry) {
        JsonNode array = entry.get("resourceArns");
        if (array == null || !array.isArray() || array.isEmpty() || array.size() > MAX_RESOURCE_ARNS_PER_BINDING) {
            throw new IllegalArgumentException(
                "IAM_GRANT resourceArns must be a JSON array of 1 to " + MAX_RESOURCE_ARNS_PER_BINDING + " ARNs");
        }
        var arns = new java.util.ArrayList<String>(array.size());
        for (JsonNode item : array) {
            if (item == null || !item.isString()) {
                throw new IllegalArgumentException("IAM_GRANT resourceArns entries must be strings");
            }
            String arn = item.stringValue();
            if (containsControlChars(arn) || arn.contains("..") || !arn.matches(RESOURCE_ARN_PATTERN)) {
                throw new IllegalArgumentException("IAM_GRANT resourceArns entry is not a valid AWS resource ARN");
            }
            int resourceStart = nthColon(arn, 5);
            String resource = resourceStart >= 0 ? arn.substring(resourceStart + 1) : "";
            if (resource.isBlank() || resource.matches("^[*:/\\s]+$")) {
                throw new IllegalArgumentException("IAM_GRANT resourceArns entry must not be wildcard-only");
            }
            arns.add(arn);
        }
        return List.copyOf(arns);
    }

    private static int nthColon(String value, int n) {
        int seen = 0;
        for (int i = 0; i < value.length(); i++) {
            if (value.charAt(i) == ':' && ++seen == n) {
                return i;
            }
        }
        return -1;
    }

    private static boolean containsControlChars(String value) {
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch < 0x20 || ch == 0x7F) {
                return true;
            }
        }
        return false;
    }

    private static void assertNoCredentialsInIamGrantEntry(JsonNode node) {
        if (node == null) {
            return;
        }
        if (node.isObject()) {
            for (var prop : node.properties()) {
                String key = prop.getKey();
                if (key != null) {
                    if (FORBIDDEN_IAM_GRANT_FIELDS.contains(key.toLowerCase(java.util.Locale.ROOT))) {
                        throw new IllegalArgumentException(
                            "IAM_GRANT dependency binding must not contain credential field");
                    }
                    assertNoCredentialPattern(key);
                }
                assertNoCredentialsInIamGrantEntry(prop.getValue());
            }
        } else if (node.isArray()) {
            for (JsonNode child : node) {
                assertNoCredentialsInIamGrantEntry(child);
            }
        } else if (node.isString()) {
            assertNoCredentialPattern(node.stringValue());
        }
    }

    private static void assertNoCredentialPattern(String value) {
        for (var pattern : IAM_GRANT_SECRET_PATTERNS) {
            if (pattern.matcher(value).find()) {
                throw new IllegalArgumentException(
                    "IAM_GRANT dependency binding must not contain credentials or secret tokens");
            }
        }
    }

    private static String requiredJsonText(JsonNode node, String field, String regex) {
        JsonNode child = node.get(field);
        if (child == null || !child.isString() || !child.stringValue().matches(regex)) {
            throw new IllegalArgumentException("Invalid or missing dependency binding field: " + field);
        }
        return child.stringValue();
    }

    private static String optionalJsonMatchingText(JsonNode node, String field, String regex) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        if (!child.isString() || !child.stringValue().matches(regex)) {
            throw new IllegalArgumentException("Invalid dependency binding field: " + field);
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

    public static String sha256Digest(byte[] utf8) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(utf8);
            return "sha256:" + HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 unavailable");
        }
    }

    public record ParsedDependencyBinding(
        String bindingId,
        String bindingMode,
        String slotName,
        String category,
        String tier,
        String principalRole,
        PinnedParameter parameter,
        int credentialVersion,
        String endpointMode,
        int maxPoolSizePerWorker,
        String iamPolicyArn,
        String region,
        List<String> resourceArns,
        String tableName,
        String tablePrefix) {
        public ParsedDependencyBinding {
            resourceArns = resourceArns == null ? List.of() : List.copyOf(resourceArns);
        }
    }

    public record DependencyCredentialPayload(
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

    public record PostgresUriParts(
        String reactiveUrl,
        String jdbcUrl,
        String username,
        String password,
        String database) {
        @Override public String toString() { return "PostgresUriParts[REDACTED]"; }
    }

    public record RedisUriParts(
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

    public record ObjectStorageParts(
        String endpoint,
        String bucket,
        String region,
        String accessKeyId,
        String secretAccessKey,
        boolean pathStyleAccess) {
        @Override public String toString() { return "ObjectStorageParts[REDACTED]"; }
    }

    public record HttpApiKeyParts(
        String baseUrl,
        String apiKey,
        String headerName,
        String authScheme) {
        @Override public String toString() { return "HttpApiKeyParts[REDACTED]"; }
    }

    static PinnedParameter parameterRequest(ConfigSourceContext context, String purpose) {
        return parameterRequest(required(context, PREFIX + purpose + "-parameter-arn"),
            required(context, PREFIX + purpose + "-parameter-version"), purpose, true);
    }

    static boolean isSnapStartInit(ConfigSourceContext context) {
        return value(context, SNAPSTART_INIT_TYPE_ENV)
            .or(() -> Optional.ofNullable(System.getenv(SNAPSTART_INIT_TYPE_ENV)))
            .map(String::trim)
            .filter(v -> SNAPSTART_INIT_TYPE_VALUE.equalsIgnoreCase(v))
            .isPresent();
    }

    private PinnedParameter optionalQuerySigningParameter(ConfigSourceContext context) {
        Optional<String> arn = value(context, QUERY_SIGNING_PARAMETER_ARN_PROPERTY).filter(v -> !v.isBlank());
        Optional<String> version = value(context, QUERY_SIGNING_PARAMETER_VERSION_PROPERTY).filter(v -> !v.isBlank());
        if (arn.isEmpty() && version.isEmpty()) {
            return null;
        }
        if (arn.isEmpty() || version.isEmpty()) {
            throw new IllegalArgumentException(
                "Both SSM parameter ARN and exact numeric version are required for query-signing");
        }
        String trimmedArn = arn.get().trim();
        if (trimmedArn.contains("..")) {
            throw new IllegalArgumentException("Invalid SSM parameter ARN for query-signing");
        }
        return parameterRequest(trimmedArn, version.get().trim(), "query-signing", true);
    }

    private String resolveQuerySigningParameter(PinnedParameter request) {
        final GetParameterResponse response;
        try {
            response = parameters.apply(request.read());
        } catch (RuntimeException failure) {
            // AWS exceptions may include request context or response bodies; never attach them.
            throw new IllegalStateException("Pinned query signing key could not be loaded");
        }
        return verifiedQuerySigningParameter(request, response);
    }

    public static String verifiedQuerySigningParameter(PinnedParameter request, GetParameterResponse response) {
        var parameter = response == null ? null : response.parameter();
        if (parameter == null || !request.arn().equals(parameter.arn())
            || !matchesParameterName(request.name(), parameter.name()) || parameter.version() == null
            || request.version() != parameter.version().longValue()
            || parameter.type() != ParameterType.SECURE_STRING || parameter.value() == null) {
            throw new IllegalStateException(
                "Pinned SSM query signing key response has invalid identity, version, or type");
        }
        ReadQueryRequestSignatureVerifier.validateSecretBytes(parameter.value());
        return parameter.value();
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

    public static PinnedParameter parameterRequest(String arn, String versionText, String purpose) {
        return parameterRequest(arn, versionText, purpose, true);
    }

    public static PinnedParameter parameterRequest(String arn, String versionText, String purpose, boolean decrypt) {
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

    private String resolveAppParameter(PinnedParameter request, ParameterType expectedType, String purpose) {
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
            throw new IllegalStateException(
                "Pinned application parameter response has invalid identity, version, type or length");
        }
        return parameter.value();
    }

    public static Map<String, String> parseAppParameterBundle(String rawJson, String purpose) {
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

    public static boolean isReservedAppKey(String key) {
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

    public static String normalizeAppKey(String key) {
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

    public static String verifiedParameter(PinnedParameter request, GetParameterResponse response) {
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

    public record PinnedParameter(String arn, String name, long version, GetParameterRequest read) {}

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

    static String verifiedSecret(GetSecretValueRequest request, GetSecretValueResponse response) {
        if (response == null || !request.secretId().equals(response.arn())
            || !request.versionId().equals(response.versionId())
            || response.secretString() == null || response.secretString().length() < 32) {
            throw new IllegalStateException("Pinned signing key response has invalid identity, version or length");
        }
        return response.secretString();
    }

    private static void requireEqual(ConfigSourceContext context, String name, String expected) {
        if (!required(context, name).equals(expected)) {
            throw new IllegalArgumentException("Unsupported deployment configuration: " + name);
        }
    }

    private static String required(ConfigSourceContext context, String name) {
        return Optional.ofNullable(context.getValue(name))
            .filter(config -> !config.isDefault())
            .map(ConfigValue::getValue).filter(v -> !v.isBlank())
            .orElseThrow(() -> new IllegalArgumentException("Explicit deployment configuration required: " + name));
    }

    private static Optional<String> value(ConfigSourceContext context, String name) {
        return Optional.ofNullable(context.getValue(name)).map(ConfigValue::getValue);
    }

    static record PinnedSecrets(Map<String, String> values) implements ConfigSource {
        PinnedSecrets { values = Map.copyOf(values); }
        @Override public Map<String, String> getProperties() { return values; }
        @Override public Set<String> getPropertyNames() { return values.keySet(); }
        @Override public String getValue(String name) { return values.get(name); }
        @Override public String getName() { return "aws-durable-pinned-signing-keys"; }
        @Override public int getOrdinal() { return PINNED_SOURCE_ORDINAL; }
        @Override public String toString() { return getName(); }
    }

    private record ReadOnlyHostDefaults(Map<String, String> values) implements ConfigSource {
        private ReadOnlyHostDefaults { values = Map.copyOf(values); }
        @Override public Map<String, String> getProperties() { return values; }
        @Override public Set<String> getPropertyNames() { return values.keySet(); }
        @Override public String getValue(String name) { return values.get(name); }
        @Override public String getName() { return "aws-durable-read-only-host-defaults"; }
        @Override public int getOrdinal() { return PINNED_SOURCE_ORDINAL; }
        @Override public String toString() { return getName(); }
    }

    public static final class DependencyBindingsManifestConfigSource implements ConfigSource {
        private final String s3Uri;
        private final String s3VersionId;
        private final String digest;
        private final String verifiedCanonicalJson;
        private final Map<String, String> values;

        public DependencyBindingsManifestConfigSource(
            String s3Uri,
            String s3VersionId,
            String digest,
            String verifiedCanonicalJson) {
            this.s3Uri = Objects.requireNonNull(s3Uri);
            this.s3VersionId = Objects.requireNonNull(s3VersionId);
            this.digest = Objects.requireNonNull(digest);
            this.verifiedCanonicalJson = Objects.requireNonNull(verifiedCanonicalJson);
            this.values = Map.of(DEPENDENCY_BINDINGS_JSON_PROPERTY, escapeConfigExpression(verifiedCanonicalJson));
        }

        boolean matches(String uri, String versionId, String expectedDigest) {
            return s3Uri.equals(uri) && s3VersionId.equals(versionId) && digest.equals(expectedDigest);
        }

        String verifiedCanonicalJson() {
            return verifiedCanonicalJson;
        }

        @Override public Map<String, String> getProperties() { return values; }
        @Override public Set<String> getPropertyNames() { return values.keySet(); }
        @Override public String getValue(String name) { return name == null ? null : values.get(name); }
        @Override public String getName() { return DEPENDENCY_BINDINGS_MANIFEST_SOURCE_NAME; }
        @Override public int getOrdinal() { return DEPENDENCY_BINDINGS_MANIFEST_SOURCE_ORDINAL; }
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
