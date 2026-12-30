package org.pipelineframework.orchestrator;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.pipelineframework.command.CommandDescriptor;
import org.pipelineframework.command.CommandDuplicatePolicy;
import org.pipelineframework.command.CommandStepSupport;
import org.pipelineframework.command.NativeCommandSelector;
import org.pipelineframework.config.expression.InlineStepContract;
import org.pipelineframework.config.expression.PureExprCanonicalizer;
import org.pipelineframework.connector.CommandPolicy;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorOperationIdentity;
import org.pipelineframework.connector.ConnectorOperationKind;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.execution.PipelineExecutionContext;
import org.pipelineframework.execution.PipelineExecutionContextHolder;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseRecord;
import org.pipelineframework.query.NativeQuerySelector;
import org.pipelineframework.query.QueryStepDescriptor;
import org.pipelineframework.query.QueryStepSupport;
import org.pipelineframework.type.CanonicalTypeCatalogue;
import tools.jackson.databind.JsonNode;

/**
 * Direct Coordinator dispatcher for class-free polyglot targets declaring
 * {@code worker-protocol=tpf-polyglot-host-v1}.
 *
 * <p>Eliminates the double-hop customer Java worker Lambda by executing class-free canonical v3
 * step transitions directly inside the Regional Coordinator via {@link CanonicalFunctionHostStep},
 * {@link CanonicalFunctionHostOneToManyStep}, {@link CanonicalFunctionHostManyToOneStep},
 * {@link CanonicalInlineExpressionStep}, Tier-2 {@code polyglot.connector} dispatch (signed with
 * AWS_IAM SigV4 and ADR-0092 HMAC-SHA256 plus pre-send {@link ForeignDispatchIntentStore} on
 * commands), and Tier-1 built-in Coordinator connectors ({@link QueryStepSupport} /
 * {@link CommandStepSupport}).</p>
 *
 * <p>Dispatch mode is selected per target protocol: a shared Coordinator stack configured with
 * {@code ASYNC_LAMBDA_CALLBACK} continues dispatching Java {@code tpf-rest-worker-v1} targets
 * asynchronously while routing {@code tpf-polyglot-host-v1} targets synchronously through this
 * dispatcher without failing closed.</p>
 */
@ApplicationScoped
public class PolyglotDirectTransitionDispatcher {

    static final String POLYGLOT_CONNECTOR_PROVIDER = "polyglot.connector";
    static final String CONNECTOR_QUERY_PATH_PREFIX = "/tpf/connector/query/";
    static final String CONNECTOR_COMMAND_PATH_PREFIX = "/tpf/connector/command/";
    static final String CONNECTOR_OPERATION_HEADER = "X-TPF-Connector-Operation";
    static final String IDEMPOTENCY_KEY_HEADER = "X-TPF-Idempotency-Key";
    static final int DEFAULT_PAYLOAD_CAP_BYTES = 65_536;
    static final int MAX_STREAM_ITEMS = 1_000;
    private static final String CONNECTOR_PROTOCOL = "polyglot-connector";
    private static final java.util.regex.Pattern SAFE_OPERATION_PATTERN =
        java.util.regex.Pattern.compile("^[A-Za-z0-9._-]{1,128}$");

    private volatile HttpClient sharedHttpClient;

    @Inject
    Instance<ForeignDispatchIntentStore> intentStores;

    @Inject
    Instance<ForeignDispatchIntentStoreProvider> intentStoreProviders;

    @Inject
    Instance<PolyglotRuntimeConfig> polyglotConfigs;

    @Inject
    Instance<WorkerRestRequestSigner> requestSigners;

    @Inject
    Instance<QueryStepSupport> queryStepSupports;

    @Inject
    Instance<CommandStepSupport> commandStepSupports;

    @Inject
    Instance<CoordinatorStepUsageRecorder> stepUsageRecorders;

    @Inject
    Instance<PipelineOrchestratorBudgetsConfig> budgetsConfigs;

    @Inject
    ControlPlaneSecretResolver secretResolver;

    @Inject
    PipelineOrchestratorConfig orchestratorConfig;

    private final ForeignDispatchIntentStore explicitIntentStore;
    private final WorkerRestRequestSigner explicitRequestSigner;
    private final boolean explicitAllowLoopbackHttp;
    private final Duration explicitRequestTimeout;
    private final int explicitMaxResponseBytes;
    private final QueryStepSupport explicitQueryStepSupport;
    private final CommandStepSupport explicitCommandStepSupport;
    private final CoordinatorStepUsageRecorder explicitStepUsageRecorder;

    public PolyglotDirectTransitionDispatcher() {
        this.explicitIntentStore = null;
        this.explicitRequestSigner = null;
        this.explicitAllowLoopbackHttp = false;
        this.explicitRequestTimeout = null;
        this.explicitMaxResponseBytes = 0;
        this.explicitQueryStepSupport = null;
        this.explicitCommandStepSupport = null;
        this.explicitStepUsageRecorder = null;
    }

    public PolyglotDirectTransitionDispatcher(
        ForeignDispatchIntentStore intentStore,
        WorkerRestRequestSigner requestSigner,
        boolean allowLoopbackHttp,
        Duration requestTimeout,
        int maxResponseBytes
    ) {
        this(intentStore, requestSigner, allowLoopbackHttp, requestTimeout, maxResponseBytes, null, null, null);
    }

    public PolyglotDirectTransitionDispatcher(
        ForeignDispatchIntentStore intentStore,
        WorkerRestRequestSigner requestSigner,
        boolean allowLoopbackHttp,
        Duration requestTimeout,
        int maxResponseBytes,
        QueryStepSupport queryStepSupport,
        CommandStepSupport commandStepSupport
    ) {
        this(intentStore, requestSigner, allowLoopbackHttp, requestTimeout, maxResponseBytes,
            queryStepSupport, commandStepSupport, null);
    }

    public PolyglotDirectTransitionDispatcher(
        ForeignDispatchIntentStore intentStore,
        WorkerRestRequestSigner requestSigner,
        boolean allowLoopbackHttp,
        Duration requestTimeout,
        int maxResponseBytes,
        QueryStepSupport queryStepSupport,
        CommandStepSupport commandStepSupport,
        CoordinatorStepUsageRecorder stepUsageRecorder
    ) {
        this.explicitIntentStore = Objects.requireNonNull(intentStore, "intentStore");
        this.explicitRequestSigner = requestSigner;
        this.explicitAllowLoopbackHttp = allowLoopbackHttp;
        this.explicitRequestTimeout = Objects.requireNonNull(requestTimeout, "requestTimeout");
        this.explicitMaxResponseBytes = maxResponseBytes;
        this.explicitQueryStepSupport = queryStepSupport;
        this.explicitCommandStepSupport = commandStepSupport;
        this.explicitStepUsageRecorder = stepUsageRecorder;
    }

    public Uni<TransitionResultEnvelope> executeTransition(
        TransitionCommandEnvelope command,
        PipelineReleaseRecord release,
        URI endpoint,
        String sharedSecretRef,
        Runnable onWorkerDispatchStart
    ) {
        return executeTransition(
            command, release, endpoint, sharedSecretRef, Optional.empty(), Optional.empty(), onWorkerDispatchStart);
    }

    public Uni<TransitionResultEnvelope> executeTransition(
        TransitionCommandEnvelope command,
        PipelineReleaseRecord release,
        URI endpoint,
        String sharedSecretRef,
        Optional<URI> connectorEndpoint,
        Optional<String> connectorSharedSecretRef,
        Runnable onWorkerDispatchStart
    ) {
        Objects.requireNonNull(command, "command");
        Objects.requireNonNull(release, "release");
        Objects.requireNonNull(endpoint, "endpoint");
        Objects.requireNonNull(sharedSecretRef, "sharedSecretRef");
        Objects.requireNonNull(connectorEndpoint, "connectorEndpoint");
        Objects.requireNonNull(connectorSharedSecretRef, "connectorSharedSecretRef");
        if (connectorEndpoint.isPresent() != connectorSharedSecretRef.isPresent()) {
            return Uni.createFrom().failure(new IllegalStateException(
                "connector-endpoint and connector-shared-secret-ref must be paired for tpf-polyglot-host-v1"));
        }
        String secret = resolveSecret(sharedSecretRef);
        Optional<String> connectorSecret = connectorSharedSecretRef.map(this::resolveSecret);
        return executeTransitionWithSecret(
            command, release, endpoint, secret, connectorEndpoint, connectorSecret, onWorkerDispatchStart);
    }

    public Uni<TransitionResultEnvelope> executeTransitionWithSecret(
        TransitionCommandEnvelope command,
        PipelineReleaseRecord release,
        URI endpoint,
        String sharedSecret,
        Runnable onWorkerDispatchStart
    ) {
        return executeTransitionWithSecret(
            command, release, endpoint, sharedSecret, Optional.empty(), Optional.empty(), onWorkerDispatchStart);
    }

    public Uni<TransitionResultEnvelope> executeTransitionWithSecret(
        TransitionCommandEnvelope command,
        PipelineReleaseRecord release,
        URI endpoint,
        String sharedSecret,
        Optional<URI> connectorEndpoint,
        Optional<String> connectorSharedSecret,
        Runnable onWorkerDispatchStart
    ) {
        Objects.requireNonNull(command, "command");
        Objects.requireNonNull(release, "release");
        Objects.requireNonNull(endpoint, "endpoint");
        Objects.requireNonNull(sharedSecret, "sharedSecret");
        Objects.requireNonNull(connectorEndpoint, "connectorEndpoint");
        Objects.requireNonNull(connectorSharedSecret, "connectorSharedSecret");

        PipelineContractDescriptor contract = release.contract();
        if (contract == null || contract.schemaVersion() < 3 || contract.canonicalTypes().isEmpty()) {
            return Uni.createFrom().failure(new IllegalArgumentException(
                "tpf-polyglot-host-v1 requires a class-free schema v3 contract with canonicalTypes"));
        }
        List<PipelineBundleStepDescriptor> allSteps = contract.steps();
        int startIndex = command.currentStepIndex();
        int stopExclusive = command.stopBeforeStepIndex() < 0
            ? allSteps.size()
            : Math.min(command.stopBeforeStepIndex(), allSteps.size());
        if (startIndex < 0 || startIndex >= allSteps.size() || stopExclusive < startIndex) {
            return Uni.createFrom().failure(new IllegalArgumentException(
                "Invalid step range [" + startIndex + ", " + stopExclusive + ") for pipeline " + contract.pipelineId()));
        }

        CanonicalTypeCatalogue catalogue = CanonicalTypeCatalogue.fromCanonicalTypes(contract.canonicalTypes());
        Map<String, String> definitionFingerprints = extractDefinitionFingerprints(contract);
        String catalogFingerprint = contract.canonicalCatalogFingerprint();
        ForeignDispatchIntentStore intentStore = resolveIntentStore();
        WorkerRestRequestSigner signer = resolveRequestSigner();
        CoordinatorStepUsageRecorder usageRecorder = resolveStepUsageRecorder();
        boolean allowLoopback = allowLoopbackHttp();
        Duration regionalTimeout = requestTimeout();
        int configuredFallbackCap = resolveFallbackPayloadCapBytes();

        Uni<Duration> timeoutUni = usageRecorder != null
            ? usageRecorder.effectiveMaxStepTimeoutAsync(command.tenantId(), regionalTimeout)
            : Uni.createFrom().item(regionalTimeout);
        Uni<Integer> payloadCapUni = usageRecorder != null
            ? usageRecorder.effectiveMaxTransitionPayloadBytesAsync(command.tenantId())
            : Uni.createFrom().item(configuredFallbackCap);

        return Uni.combine().all().unis(timeoutUni, payloadCapUni).asTuple().chain(limits -> {
            Duration timeout = limits.getItem1();
            int rawCap = limits.getItem2();
            int payloadCapBytes = rawCap > 0 ? Math.min(rawCap, maxResponseBytes()) : Math.min(DEFAULT_PAYLOAD_CAP_BYTES, maxResponseBytes());

            TransitionDispatchScope dispatchScope = new TransitionDispatchScope(
                command.tenantId(),
                command.executionId(),
                command.executionVersion(),
                command.attempt(),
                command.transitionKey());

            List<PipelineBundleStepDescriptor> slice = allSteps.subList(startIndex, stopExclusive);
            if (slice.isEmpty()) {
                return Uni.createFrom().item(TransitionResultEnvelope.completedTerminalInputPassthrough());
            }

            PipelineBundleStepDescriptor firstStep = slice.getFirst();
            String firstInputType = firstStep.inputTypeId();
            String firstInputFp = requireFingerprint(definitionFingerprints, firstInputType, firstStep.authoredName());
            byte[] inputBytes = command.payload().getBytes(StandardCharsets.UTF_8);
            if (inputBytes.length > payloadCapBytes) {
                return Uni.createFrom().failure(CanonicalFunctionHostSupport.nonRetryable(
                    "Polyglot input payload (" + inputBytes.length + " bytes) exceeds limit of "
                        + payloadCapBytes + " bytes",
                    startIndex, Optional.ofNullable(firstStep.authoredName())));
            }
            TypedDurablePayload initialPayload = new TypedDurablePayload(
                firstInputType,
                firstInputFp,
                catalogFingerprint,
                JsonDurablePayloadCodec.ENCODING,
                JsonDurablePayloadCodec.ENCODING_VERSION,
                inputBytes);

            java.util.concurrent.atomic.AtomicBoolean dispatchStarted = new java.util.concurrent.atomic.AtomicBoolean();
            java.util.concurrent.atomic.AtomicLong workerStartNanos = new java.util.concurrent.atomic.AtomicLong();
            Runnable markDispatchStart = () -> {
                if (dispatchStarted.compareAndSet(false, true)) {
                    workerStartNanos.set(System.nanoTime());
                    if (onWorkerDispatchStart != null) {
                        onWorkerDispatchStart.run();
                    }
                }
            };

            return Uni.createFrom().<TransitionResultEnvelope>deferred(() -> {
                Optional<TransitionDispatchScope> previousScope = TransitionDispatchScopeHolder.get();
                TransitionDispatchScopeHolder.set(dispatchScope);
                Uni<List<TypedDurablePayload>> chain = Uni.createFrom().item(List.of(initialPayload));
                for (PipelineBundleStepDescriptor step : slice) {
                    if (step.parallel() != null && !step.parallel().isEmpty()) {
                        return Uni.createFrom().failure(new UnsupportedOperationException(
                            "Parallel execution arms are not yet supported on tpf-polyglot-host-v1 (step '"
                                + step.authoredName() + "')"));
                    }
                    if (step.deferredCompletion() != null && !step.deferredCompletion().isEmpty()) {
                        return Uni.createFrom().failure(new UnsupportedOperationException(
                            "Deferred Await completion steps are not yet supported on tpf-polyglot-host-v1 (step '"
                                + step.authoredName() + "')"));
                    }
                    String stepId = toKebabCase(step.authoredName());
                    String kind = step.kind() == null ? "internal" : step.kind().trim().toLowerCase(Locale.ROOT);
                    String cardinality = normalizeCardinality(step.cardinality());
                    String inType = step.inputTypeId();
                    String outType = step.outputTypeId();
                    String inFp = requireFingerprint(definitionFingerprints, inType, stepId);
                    String outFp = requireFingerprint(definitionFingerprints, outType, stepId);

                    if ("expression".equals(kind)) {
                        if (step.inlineExpression() == null || step.inlineExpression().isEmpty()) {
                            return Uni.createFrom().failure(new IllegalStateException(
                                "Polyglot expression step '" + step.authoredName() + "' is missing inlineExpression"));
                        }
                        InlineStepContract exprContract = PureExprCanonicalizer.fromStepMap(step.inlineExpression());
                        CanonicalInlineExpressionStep exprStep = new CanonicalInlineExpressionStep(
                            new CanonicalInlineExpressionStep.Spec(
                                stepId, step.index(), exprContract, inFp, outFp, catalogFingerprint, catalogue));
                        chain = chain.chain(items -> mapAll(items, exprStep::applyOneToOne));
                    } else if ("internal".equals(kind)) {
                        switch (cardinality) {
                            case "ONE_TO_ONE" -> {
                                CanonicalFunctionHostStep fnStep = new CanonicalFunctionHostStep(
                                    new CanonicalFunctionHostStep.Spec(
                                        stepId, step.index(), inType, inFp, outType, outFp,
                                        catalogFingerprint, catalogue, endpoint, sharedSecret,
                                        timeout, Optional.of("cmd-" + stepId), intentStore, payloadCapBytes),
                                    allowLoopback,
                                    signer);
                                chain = chain.chain(items -> mapAll(items, item -> {
                                    markDispatchStart.run();
                                    return fnStep.applyOneToOne(item);
                                }));
                            }
                            case "ONE_TO_MANY" -> {
                                CanonicalFunctionHostOneToManyStep streamStep = new CanonicalFunctionHostOneToManyStep(
                                    new CanonicalFunctionHostOneToManyStep.Spec(
                                        stepId, step.index(), inType, inFp, outType, outFp,
                                        catalogFingerprint, catalogue, endpoint, sharedSecret,
                                        timeout, timeout, Optional.of("cmd-" + stepId), intentStore, payloadCapBytes),
                                    allowLoopback,
                                    signer);
                                chain = chain.chain(items -> flatMapAllBounded(items, item -> {
                                    markDispatchStart.run();
                                    return streamStep.applyOneToMany(item);
                                }, MAX_STREAM_ITEMS, payloadCapBytes, stepId, step.index()));
                            }
                            case "MANY_TO_ONE" -> {
                                CanonicalFunctionHostManyToOneStep reduceStep = new CanonicalFunctionHostManyToOneStep(
                                    new CanonicalFunctionHostManyToOneStep.Spec(
                                        stepId, step.index(), inType, inFp, outType, outFp,
                                        catalogFingerprint, catalogue, endpoint, sharedSecret,
                                        timeout, Optional.of("cmd-" + stepId), intentStore, payloadCapBytes),
                                    allowLoopback,
                                    signer);
                                chain = chain.chain(items -> {
                                    markDispatchStart.run();
                                    return reduceStep.applyReduce(Multi.createFrom().iterable(items)).map(List::of);
                                });
                            }
                            case "MANY_TO_MANY" -> {
                                return Uni.createFrom().failure(new IllegalArgumentException(
                                    "MANY_TO_MANY streaming is not supported on tpf-polyglot-host-v1 (step '"
                                        + step.authoredName() + "')"));
                            }
                            default -> {
                                return Uni.createFrom().failure(new IllegalArgumentException(
                                    "Unsupported cardinality '" + step.cardinality() + "' for step '" + step.authoredName() + "'"));
                            }
                        }
                    } else if ("query".equals(kind) || "command".equals(kind)) {
                        ConnectorStepMetadata connMeta;
                        try {
                            connMeta = ConnectorStepMetadata.fromStep(step);
                        } catch (RuntimeException invalid) {
                            return Uni.createFrom().failure(invalid);
                        }
                        if (POLYGLOT_CONNECTOR_PROVIDER.equals(connMeta.provider())) {
                            if (connectorEndpoint.isEmpty() || connectorSharedSecret.isEmpty()
                                || connectorSharedSecret.get().isBlank()) {
                                return Uni.createFrom().failure(new IllegalStateException(
                                    "Tier-2 polyglot.connector step '" + step.authoredName()
                                        + "' requires connector-endpoint and connector-shared-secret-ref"));
                            }
                            URI connBaseUri = connectorEndpoint.get();
                            RegisteredRestWorkerTargets.normalizeOrigin(connBaseUri.toString(), allowLoopback);
                            String connSecret = connectorSharedSecret.get();
                            if ("query".equals(kind)) {
                                if (!"ONE_TO_ONE".equals(cardinality)) {
                                    return Uni.createFrom().failure(new IllegalArgumentException(
                                        "Tier-2 polyglot.connector query step '" + step.authoredName()
                                            + "' supports ONE_TO_ONE cardinality only"));
                                }
                                chain = chain.chain(items -> mapAll(items, input -> invokeTier2Query(
                                    stepId, step.index(), connMeta, inType, inFp, outType, outFp,
                                    catalogFingerprint, catalogue, connBaseUri, connSecret,
                                    signer, timeout, payloadCapBytes, input, markDispatchStart)));
                            } else {
                                if (!"ONE_TO_ONE".equals(cardinality)) {
                                    return Uni.createFrom().failure(new IllegalArgumentException(
                                        "Tier-2 polyglot.connector command step '" + step.authoredName()
                                            + "' supports ONE_TO_ONE cardinality only"));
                                }
                                chain = chain.chain(items -> mapAll(items, input -> invokeTier2Command(
                                    command, stepId, step.index(), connMeta, inType, inFp, outType, outFp,
                                    catalogFingerprint, catalogue, connBaseUri, connSecret,
                                    intentStore, signer, timeout, payloadCapBytes, input, markDispatchStart)));
                            }
                        } else if ("query".equals(kind)) {
                            QueryStepSupport querySupport = resolveQueryStepSupport();
                            if (querySupport == null) {
                                return Uni.createFrom().failure(new IllegalStateException(
                                    "QueryStepSupport is required for Tier-1 connector query step '"
                                        + step.authoredName() + "' (provider=" + connMeta.provider() + ")"));
                            }
                            if ("ONE_TO_ONE".equals(cardinality)) {
                                chain = chain.chain(items -> mapAll(items, input -> {
                                    markDispatchStart.run();
                                    return invokeTier1QueryOneToOne(
                                        querySupport, command, stepId, step.index(), connMeta,
                                        inType, inFp, outType, outFp, catalogFingerprint, catalogue, input);
                                }));
                            } else if ("ONE_TO_MANY".equals(cardinality)) {
                                chain = chain.chain(items -> flatMapAllBounded(items, input -> {
                                    markDispatchStart.run();
                                    return invokeTier1QueryOneToMany(
                                        querySupport, command, stepId, step.index(), connMeta,
                                        inType, inFp, outType, outFp, catalogFingerprint, catalogue, input);
                                }, MAX_STREAM_ITEMS, payloadCapBytes, stepId, step.index()));
                            } else {
                                return Uni.createFrom().failure(new IllegalArgumentException(
                                    "Unsupported query cardinality '" + step.cardinality() + "' for step '" + step.authoredName() + "'"));
                            }
                        } else {
                            CommandStepSupport commandSupport = resolveCommandStepSupport();
                            if (commandSupport == null) {
                                return Uni.createFrom().failure(new IllegalStateException(
                                    "CommandStepSupport is required for Tier-1 connector command step '"
                                        + step.authoredName() + "' (provider=" + connMeta.provider() + ")"));
                            }
                            if (!"ONE_TO_ONE".equals(cardinality)) {
                                return Uni.createFrom().failure(new IllegalArgumentException(
                                    "Tier-1 connector command step '" + step.authoredName()
                                        + "' supports ONE_TO_ONE cardinality only"));
                            }
                            chain = chain.chain(items -> mapAll(items, input -> {
                                markDispatchStart.run();
                                return invokeTier1Command(
                                    commandSupport, command, stepId, step.index(), connMeta,
                                    inType, inFp, outType, outFp, catalogFingerprint, catalogue, input);
                            }));
                        }
                    } else {
                        return Uni.createFrom().failure(new IllegalStateException(
                            "Unsupported step kind '" + kind + "' on tpf-polyglot-host-v1 (step '" + step.authoredName() + "')"));
                    }
                }

                return chain.chain(outputs -> {
                    long responseBytes = 0L;
                    List<SerializedTransitionPayload> encoded = new ArrayList<>(outputs.size());
                    for (TypedDurablePayload out : outputs) {
                        responseBytes += out.payload().length;
                        if (responseBytes > payloadCapBytes) {
                            return Uni.createFrom().<TransitionResultEnvelope>failure(CanonicalFunctionHostSupport.nonRetryable(
                                "Polyglot output payload (" + responseBytes + " bytes) exceeds limit of "
                                    + payloadCapBytes + " bytes",
                                startIndex, Optional.ofNullable(firstStep.authoredName())));
                        }
                        encoded.add(new SerializedTransitionPayload(
                            out.canonicalTypeId(),
                            JsonDurablePayloadCodec.ENCODING,
                            new String(out.payload(), StandardCharsets.UTF_8)));
                    }
                    TransitionResultEnvelope env = new TransitionResultEnvelope(
                        TransitionWorkerOutcome.COMPLETED, encoded, null, null);
                    return recordUsageIfWired(usageRecorder, command, firstStep.authoredName(),
                        workerStartNanos.get(), timeout, inputBytes.length, responseBytes,
                        StepUsageStatus.COMPLETED, outputs.size()).replaceWith(env);
                }).onFailure().call(failure -> recordUsageIfWired(
                    usageRecorder, command, firstStep.authoredName(),
                    workerStartNanos.get(), timeout, inputBytes.length, 0L,
                    StepUsageStatus.FAILED, 0L)
                    .onFailure().recoverWithNull())
                .onTermination().invoke(() -> previousScope.ifPresentOrElse(
                    TransitionDispatchScopeHolder::set, TransitionDispatchScopeHolder::clear));
            });
        });
    }

    private Uni<TypedDurablePayload> invokeTier2Query(
        String stepId,
        int stepIndex,
        ConnectorStepMetadata connMeta,
        String inType,
        String inFp,
        String outType,
        String outFp,
        String catalogFingerprint,
        CanonicalTypeCatalogue catalogue,
        URI connectorBaseUri,
        String connectorSecret,
        WorkerRestRequestSigner signer,
        Duration timeout,
        int maxResponseBytes,
        TypedDurablePayload input,
        Runnable onDispatchIoStart
    ) {
        CanonicalFunctionHostSupport.CapturedContext captured = CanonicalFunctionHostSupport.CapturedContext.capture();
        return Uni.createFrom().emitter(emitter ->
            Infrastructure.getDefaultWorkerPool().execute(() -> {
                CanonicalFunctionHostSupport.CapturedContext previous = captured.install();
                try {
                    String normalizedInput = CanonicalFunctionHostSupport.validateCanonicalInput(
                        input, stepId, stepIndex, Optional.of("qry-" + stepId),
                        inType, inFp, catalogFingerprint, catalogue);
                    String path = CONNECTOR_QUERY_PATH_PREFIX + connMeta.operation();
                    URI targetUri = resolveEndpointPath(connectorBaseUri, path);
                    Map<String, Object> body = new LinkedHashMap<>();
                    body.put("operation", connMeta.operation());
                    body.put("input", CanonicalFunctionHostSupport.json().readTree(normalizedInput));
                    body.put("secrets", Map.of());
                    connMeta.scope().ifPresent(s -> body.put("scope", s));
                    byte[] bodyBytes = CanonicalFunctionHostSupport.json().writeValueAsBytes(body);
                    long startedNanos = System.nanoTime();
                    long deadlineMs = timeout.toMillis();

                    HttpResponse<byte[]> response;
                    HttpClient client = httpClient(timeout);
                    try {
                        HttpRequest.Builder builder = HttpRequest.newBuilder(targetUri)
                            .timeout(timeout)
                            .header("Content-Type", "application/json")
                            .header("Accept", "application/json")
                            .header(CONNECTOR_OPERATION_HEADER, connMeta.operation())
                            .POST(HttpRequest.BodyPublishers.ofByteArray(bodyBytes));
                        signConnectorHeaders(builder, connectorSecret, path, bodyBytes, Optional.empty());
                        if (signer != null) {
                            signer.sign(builder, bodyBytes);
                        }
                        if (onDispatchIoStart != null) {
                            onDispatchIoStart.run();
                        }
                        response = client.send(
                            builder.build(),
                            CanonicalFunctionHostSupport.boundedByteArrayBodyHandler(maxResponseBytes));
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new TransitionWorkerFailureException(
                            "Interrupted invoking Tier-2 connector query " + stepId, interrupted,
                            stepIndex, Optional.of("qry-" + stepId));
                    } catch (IOException transportFailure) {
                        throw new TransitionWorkerFailureException(
                            "Transport error invoking Tier-2 connector query " + stepId + ": "
                                + transportFailure.getMessage(),
                            transportFailure, stepIndex, Optional.of("qry-" + stepId));
                    }

                    int status = response.statusCode();
                    if (status == 401 || status == 403) {
                        throw CanonicalFunctionHostSupport.nonRetryable(
                            "Tier-2 connector rejected authentication for query " + stepId + " (HTTP " + status + ")",
                            stepIndex, Optional.of("qry-" + stepId));
                    }
                    if (status != 200) {
                        throw new TransitionWorkerFailureException(
                            "Tier-2 connector query " + stepId + " returned HTTP " + status,
                            stepIndex, Optional.of("qry-" + stepId));
                    }
                    JsonNode envelope = CanonicalFunctionHostSupport.readStrictObject(
                        response.body(), maxResponseBytes, CONNECTOR_PROTOCOL, targetUri,
                        startedNanos, deadlineMs, stepId);
                    String outcome = envelope.path("outcome").asText("");
                    TypedDurablePayload result = switch (outcome) {
                        case "FOUND" -> validateCanonicalNodePayload(
                            envelope.get("payload"), outType, outFp, catalogFingerprint, catalogue,
                            stepId, stepIndex, Optional.of("qry-" + stepId),
                            CONNECTOR_PROTOCOL, targetUri, startedNanos, deadlineMs, false);
                        case "NOT_FOUND", "AUTH_REQUIRED", "TERMINAL_FAILURE" ->
                            throw CanonicalFunctionHostSupport.nonRetryable(
                                "Tier-2 connector query " + stepId + " failed with " + outcome + ": "
                                    + envelope.path("code").asText(outcome),
                                stepIndex, Optional.of("qry-" + stepId));
                        case "TEMPORARILY_UNAVAILABLE" ->
                            throw new TransitionWorkerFailureException(
                                "Tier-2 connector query " + stepId + " temporarily unavailable: "
                                    + envelope.path("code").asText("temporarily-unavailable"),
                                stepIndex, Optional.of("qry-" + stepId));
                        default -> throw CanonicalFunctionHostSupport.nonRetryable(
                            "Tier-2 connector query " + stepId + " returned invalid outcome '" + outcome + "'",
                            stepIndex, Optional.of("qry-" + stepId));
                    };
                    emitter.complete(result);
                } catch (Throwable failure) {
                    emitter.fail(failure);
                } finally {
                    previous.restore();
                }
            }));
    }

    private Uni<TypedDurablePayload> invokeTier2Command(
        TransitionCommandEnvelope command,
        String stepId,
        int stepIndex,
        ConnectorStepMetadata connMeta,
        String inType,
        String inFp,
        String outType,
        String outFp,
        String catalogFingerprint,
        CanonicalTypeCatalogue catalogue,
        URI connectorBaseUri,
        String connectorSecret,
        ForeignDispatchIntentStore intentStore,
        WorkerRestRequestSigner signer,
        Duration timeout,
        int maxResponseBytes,
        TypedDurablePayload input,
        Runnable onDispatchIoStart
    ) {
        CanonicalFunctionHostSupport.CapturedContext captured = CanonicalFunctionHostSupport.CapturedContext.capture();
        return Uni.createFrom().emitter(emitter ->
            Infrastructure.getDefaultWorkerPool().execute(() -> {
                CanonicalFunctionHostSupport.CapturedContext previous = captured.install();
                try {
                    Optional<String> cmdIdOpt = Optional.of("cmd-" + stepId);
                    String normalizedInput = CanonicalFunctionHostSupport.validateCanonicalInput(
                        input, stepId, stepIndex, cmdIdOpt,
                        inType, inFp, catalogFingerprint, catalogue);
                    String path = CONNECTOR_COMMAND_PATH_PREFIX + connMeta.operation() + "/dispatch";
                    URI targetUri = resolveEndpointPath(connectorBaseUri, path);
                    String idempotencyKey = deterministicIdempotencyKey(command, stepIndex);
                    Map<String, Object> dispatchIdentity = new LinkedHashMap<>();
                    dispatchIdentity.put("commandId", stepId + ":" + command.executionId());
                    dispatchIdentity.put("occurrenceId", command.transitionKey());
                    dispatchIdentity.put("attemptId", "a-" + command.attempt());
                    dispatchIdentity.put("providerIdempotencyKey", idempotencyKey);

                    Map<String, Object> body = new LinkedHashMap<>();
                    body.put("operation", connMeta.operation());
                    body.put("input", CanonicalFunctionHostSupport.json().readTree(normalizedInput));
                    body.put("dispatchIdentity", dispatchIdentity);
                    body.put("secrets", Map.of());
                    connMeta.scope().ifPresent(s -> body.put("scope", s));
                    byte[] bodyBytes = CanonicalFunctionHostSupport.json().writeValueAsBytes(body);
                    long startedNanos = System.nanoTime();
                    long deadlineMs = timeout.toMillis();

                    Optional<ForeignDispatchIntent> reservedIntent = CanonicalFunctionHostSupport.reserveDispatchIntent(
                        intentStore, captured.dispatchScope(), stepIndex, stepId,
                        targetUri, bodyBytes, CONNECTOR_PROTOCOL, startedNanos, deadlineMs);

                    HttpRequest.Builder builder = HttpRequest.newBuilder(targetUri)
                        .timeout(timeout)
                        .header("Content-Type", "application/json")
                        .header("Accept", "application/json")
                        .header(CONNECTOR_OPERATION_HEADER, connMeta.operation())
                        .POST(HttpRequest.BodyPublishers.ofByteArray(bodyBytes));
                    try {
                        signConnectorHeaders(builder, connectorSecret, path, bodyBytes, Optional.of(idempotencyKey));
                        if (signer != null) {
                            signer.sign(builder, bodyBytes);
                        }
                    } catch (RuntimeException signingFailure) {
                        CanonicalFunctionHostSupport.settleDispatchIntent(
                            intentStore, reservedIntent,
                            ForeignDispatchIntentStore.SettlementStatus.VALIDATED_TERMINAL);
                        throw signingFailure;
                    }

                    HttpResponse<byte[]> response;
                    HttpClient client = httpClient(timeout);
                    try {
                        if (onDispatchIoStart != null) {
                            onDispatchIoStart.run();
                        }
                        response = client.send(
                            builder.build(),
                            CanonicalFunctionHostSupport.boundedByteArrayBodyHandler(maxResponseBytes));
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        CanonicalFunctionHostSupport.settleDispatchIntent(
                            intentStore, reservedIntent, ForeignDispatchIntentStore.SettlementStatus.UNCERTAIN);
                        throw CanonicalFunctionHostSupport.unknownOutcome(CONNECTOR_PROTOCOL, targetUri,
                            startedNanos, deadlineMs,
                            "Interrupted awaiting Tier-2 connector command " + stepId, Optional.of(interrupted));
                    } catch (IOException transportFailure) {
                        CanonicalFunctionHostSupport.settleDispatchIntent(
                            intentStore, reservedIntent, ForeignDispatchIntentStore.SettlementStatus.UNCERTAIN);
                        throw CanonicalFunctionHostSupport.unknownOutcome(CONNECTOR_PROTOCOL, targetUri,
                            startedNanos, deadlineMs,
                            "Uncertain transport outcome invoking Tier-2 connector command " + stepId + ": "
                                + transportFailure.getMessage(),
                            Optional.of(transportFailure));
                    }

                    try {
                        int status = response.statusCode();
                        if (status == 401 || status == 403) {
                            throw CanonicalFunctionHostSupport.nonRetryable(
                                "Tier-2 connector rejected authentication for command " + stepId + " (HTTP " + status + ")",
                                stepIndex, cmdIdOpt);
                        }
                        if (status != 200) {
                            throw CanonicalFunctionHostSupport.unknownOutcome(CONNECTOR_PROTOCOL, targetUri,
                                startedNanos, deadlineMs,
                                "Uncertain HTTP status " + status + " from Tier-2 connector command " + stepId,
                                Optional.empty());
                        }
                        JsonNode envelope = CanonicalFunctionHostSupport.readStrictObject(
                            response.body(), maxResponseBytes, CONNECTOR_PROTOCOL, targetUri,
                            startedNanos, deadlineMs, stepId);
                        String outcome = envelope.path("outcome").asText("");
                        TypedDurablePayload result = switch (outcome) {
                            case "SUCCEEDED" -> validateCanonicalNodePayload(
                                envelope.get("payload"), outType, outFp, catalogFingerprint, catalogue,
                                stepId, stepIndex, cmdIdOpt,
                                CONNECTOR_PROTOCOL, targetUri, startedNanos, deadlineMs, true);
                            case "RETRYABLE_FAILURE" -> throw new TransitionWorkerFailureException(
                                "Tier-2 connector command " + stepId + " retryable failure: "
                                    + envelope.path("code").asText("retryable-failure"),
                                stepIndex, cmdIdOpt);
                            case "TERMINAL_FAILURE" -> throw CanonicalFunctionHostSupport.nonRetryable(
                                "Tier-2 connector command " + stepId + " terminal failure: "
                                    + envelope.path("code").asText("terminal-failure"),
                                stepIndex, cmdIdOpt);
                            default -> throw CanonicalFunctionHostSupport.unknownOutcome(
                                CONNECTOR_PROTOCOL, targetUri, startedNanos, deadlineMs,
                                "Tier-2 connector command " + stepId + " returned ambiguous outcome '" + outcome + "'",
                                Optional.empty());
                        };
                        CanonicalFunctionHostSupport.settleDispatchIntent(
                            intentStore, reservedIntent,
                            ForeignDispatchIntentStore.SettlementStatus.VALIDATED_SUCCEEDED);
                        emitter.complete(result);
                    } catch (RuntimeException failure) {
                        CanonicalFunctionHostSupport.settleDispatchIntent(
                            intentStore, reservedIntent,
                            CanonicalFunctionHostSupport.settlementForFailure(failure));
                        throw failure;
                    }
                } catch (Throwable failure) {
                    emitter.fail(failure);
                } finally {
                    previous.restore();
                }
            }));
    }

    private Uni<TypedDurablePayload> invokeTier1QueryOneToOne(
        QueryStepSupport querySupport,
        TransitionCommandEnvelope command,
        String stepId,
        int stepIndex,
        ConnectorStepMetadata connMeta,
        String inType,
        String inFp,
        String outType,
        String outFp,
        String catalogFingerprint,
        CanonicalTypeCatalogue catalogue,
        TypedDurablePayload input
    ) {
        return Uni.createFrom().deferred(() -> {
            String normalizedInput = CanonicalFunctionHostSupport.validateCanonicalInput(
                input, stepId, stepIndex, Optional.of("qry-" + stepId),
                inType, inFp, catalogFingerprint, catalogue);
            JsonNode inputNode = readJsonNode(normalizedInput, stepId);
            QueryStepDescriptor descriptor = QueryStepDescriptor.nativeQuery(
                stepId,
                JsonNode.class.getName(),
                JsonNode.class.getName(),
                "ONE_TO_ONE",
                new NativeQuerySelector(
                    ConnectorBindingName.of(connMeta.bindingName()),
                    new ConnectorOperationIdentity(
                        ConnectorProviderId.of(connMeta.provider()),
                        connMeta.operation(),
                        ConnectorOperationKind.QUERY,
                        connMeta.operationVersion()),
                    connMeta.bindingVersion()),
                connMeta.operationConfig());
            Optional<PipelineExecutionContext> prev = PipelineExecutionContextHolder.get();
            PipelineExecutionContextHolder.set(stepExecutionContext(command, stepIndex));
            return querySupport.queryOneToOne(descriptor, inputNode, JsonNode.class)
                .map(out -> toValidatedPayload(out, outType, outFp, catalogFingerprint, catalogue, stepId, stepIndex))
                .onTermination().invoke(() -> prev.ifPresentOrElse(
                    PipelineExecutionContextHolder::set, PipelineExecutionContextHolder::clear));
        });
    }

    private Multi<TypedDurablePayload> invokeTier1QueryOneToMany(
        QueryStepSupport querySupport,
        TransitionCommandEnvelope command,
        String stepId,
        int stepIndex,
        ConnectorStepMetadata connMeta,
        String inType,
        String inFp,
        String outType,
        String outFp,
        String catalogFingerprint,
        CanonicalTypeCatalogue catalogue,
        TypedDurablePayload input
    ) {
        return Multi.createFrom().deferred(() -> {
            String normalizedInput = CanonicalFunctionHostSupport.validateCanonicalInput(
                input, stepId, stepIndex, Optional.of("qry-" + stepId),
                inType, inFp, catalogFingerprint, catalogue);
            JsonNode inputNode = readJsonNode(normalizedInput, stepId);
            QueryStepDescriptor descriptor = QueryStepDescriptor.nativeStreamingQuery(
                stepId,
                JsonNode.class.getName(),
                JsonNode.class.getName(),
                new NativeQuerySelector(
                    ConnectorBindingName.of(connMeta.bindingName()),
                    new ConnectorOperationIdentity(
                        ConnectorProviderId.of(connMeta.provider()),
                        connMeta.operation(),
                        ConnectorOperationKind.QUERY,
                        connMeta.operationVersion()),
                    connMeta.bindingVersion()),
                connMeta.operationConfig(),
                List.of());
            Optional<PipelineExecutionContext> prev = PipelineExecutionContextHolder.get();
            PipelineExecutionContextHolder.set(stepExecutionContext(command, stepIndex));
            return querySupport.queryOneToMany(descriptor, inputNode, JsonNode.class)
                .map(out -> toValidatedPayload(out, outType, outFp, catalogFingerprint, catalogue, stepId, stepIndex))
                .onTermination().invoke(() -> prev.ifPresentOrElse(
                    PipelineExecutionContextHolder::set, PipelineExecutionContextHolder::clear));
        });
    }

    private Uni<TypedDurablePayload> invokeTier1Command(
        CommandStepSupport commandSupport,
        TransitionCommandEnvelope command,
        String stepId,
        int stepIndex,
        ConnectorStepMetadata connMeta,
        String inType,
        String inFp,
        String outType,
        String outFp,
        String catalogFingerprint,
        CanonicalTypeCatalogue catalogue,
        TypedDurablePayload input
    ) {
        return Uni.createFrom().deferred(() -> {
            String normalizedInput = CanonicalFunctionHostSupport.validateCanonicalInput(
                input, stepId, stepIndex, Optional.of("cmd-" + stepId),
                inType, inFp, catalogFingerprint, catalogue);
            JsonNode inputNode = readJsonNode(normalizedInput, stepId);
            String idempotencyKey = deterministicIdempotencyKey(command, stepIndex);
            CommandDescriptor descriptor = CommandDescriptor.nativeCommand(
                stepId,
                new NativeCommandSelector(
                    Optional.of(ConnectorBindingName.of(connMeta.bindingName())),
                    new ConnectorOperationIdentity(
                        ConnectorProviderId.of(connMeta.provider()),
                        connMeta.operation(),
                        ConnectorOperationKind.COMMAND,
                        connMeta.operationVersion()),
                    connMeta.bindingVersion(),
                    CommandPolicy.none()),
                JsonNode.class.getName(),
                JsonNode.class.getName(),
                "polyglot-transition-key",
                CommandDuplicatePolicy.RETURN_RECORDED,
                connMeta.operationConfig());
            Optional<PipelineExecutionContext> prev = PipelineExecutionContextHolder.get();
            PipelineExecutionContextHolder.set(stepExecutionContext(command, stepIndex));
            return commandSupport.<JsonNode, Object>execute(descriptor, (d, i) -> idempotencyKey, inputNode)
                .map(out -> toValidatedPayload(out, outType, outFp, catalogFingerprint, catalogue, stepId, stepIndex))
                .onTermination().invoke(() -> prev.ifPresentOrElse(
                    PipelineExecutionContextHolder::set, PipelineExecutionContextHolder::clear));
        });
    }

    private static TypedDurablePayload validateCanonicalNodePayload(
        JsonNode payloadNode,
        String outType,
        String outFp,
        String catalogFingerprint,
        CanonicalTypeCatalogue catalogue,
        String stepId,
        int stepIndex,
        Optional<String> cmdIdOpt,
        String protocol,
        URI targetUri,
        long startedNanos,
        long deadlineMs,
        boolean unknownOnViolation
    ) {
        if (payloadNode == null || payloadNode.isNull()) {
            String msg = "Tier-2 connector returned missing payload for step " + stepId;
            throw unknownOnViolation
                ? CanonicalFunctionHostSupport.unknownOutcome(protocol, targetUri, startedNanos, deadlineMs, msg, Optional.empty())
                : CanonicalFunctionHostSupport.nonRetryable(msg, stepIndex, cmdIdOpt);
        }
        try {
            String canonicalOutput = catalogue.validateAndCanonicalize(
                outType, CanonicalFunctionHostSupport.json().writeValueAsString(payloadNode));
            return new TypedDurablePayload(
                outType, outFp, catalogFingerprint,
                JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
                canonicalOutput.getBytes(StandardCharsets.UTF_8));
        } catch (RuntimeException schemaViolation) {
            String msg = "Tier-2 connector output violated canonical schema for " + outType + ": " + schemaViolation.getMessage();
            throw unknownOnViolation
                ? CanonicalFunctionHostSupport.unknownOutcome(protocol, targetUri, startedNanos, deadlineMs, msg, Optional.of(schemaViolation))
                : CanonicalFunctionHostSupport.nonRetryable(msg, stepIndex, cmdIdOpt);
        }
    }

    private static TypedDurablePayload toValidatedPayload(
        Object output,
        String outType,
        String outFp,
        String catalogFingerprint,
        CanonicalTypeCatalogue catalogue,
        String stepId,
        int stepIndex
    ) {
        if (output == null) {
            throw CanonicalFunctionHostSupport.nonRetryable(
                "Tier-1 connector step " + stepId + " returned null payload", stepIndex, Optional.of(stepId));
        }
        String rawJson = output instanceof JsonNode node
            ? node.toString()
            : CanonicalFunctionHostSupport.json().valueToTree(output).toString();
        String canonicalOutput = catalogue.validateAndCanonicalize(outType, rawJson);
        return new TypedDurablePayload(
            outType, outFp, catalogFingerprint,
            JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            canonicalOutput.getBytes(StandardCharsets.UTF_8));
    }

    private static JsonNode readJsonNode(String json, String stepId) {
        try {
            JsonNode node = CanonicalFunctionHostSupport.strictReader().readTree(json);
            if (node == null || node.isNull()) {
                throw new IllegalArgumentException("Input payload for step " + stepId + " must not be null");
            }
            return node;
        } catch (tools.jackson.core.JacksonException failure) {
            throw new IllegalArgumentException("Invalid JSON input for step " + stepId, failure);
        }
    }

    private static void signConnectorHeaders(
        HttpRequest.Builder builder,
        String sharedSecret,
        String path,
        byte[] bodyBytes,
        Optional<String> idempotencyKey
    ) {
        String timestamp = Instant.now().toString();
        String nonce = UUID.randomUUID().toString();
        String signature = TransitionWorkerSignature.sign(
            sharedSecret, "POST", path, timestamp, nonce, bodyBytes);
        builder
            .header(TransitionWorkerSignature.TIMESTAMP_HEADER, timestamp)
            .header(TransitionWorkerSignature.NONCE_HEADER, nonce)
            .header(TransitionWorkerSignature.SIGNATURE_HEADER, signature);
        idempotencyKey.ifPresent(key -> builder.header(IDEMPOTENCY_KEY_HEADER, key));
    }

    private static URI resolveEndpointPath(URI baseUri, String path) {
        String base = baseUri.toString();
        while (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        return URI.create(base + path);
    }

    private static String deterministicIdempotencyKey(TransitionCommandEnvelope command, int stepIndex) {
        return command.tenantId() + ":" + command.executionId() + ":" + stepIndex + ":" + command.transitionKey();
    }

    private static PipelineExecutionContext stepExecutionContext(TransitionCommandEnvelope command, int stepIndex) {
        return new PipelineExecutionContext(
            command.tenantId(),
            command.executionId(),
            command.pipelineId(),
            command.contractVersion(),
            command.releaseVersion(),
            stepIndex,
            Optional.ofNullable(command.transitionKey()),
            Optional.ofNullable(command.traceId()));
    }

    private static Uni<List<TypedDurablePayload>> mapAll(
        List<TypedDurablePayload> items,
        java.util.function.Function<TypedDurablePayload, Uni<TypedDurablePayload>> fn
    ) {
        if (items.size() == 1) {
            return fn.apply(items.getFirst()).map(List::of);
        }
        Uni<List<TypedDurablePayload>> acc = Uni.createFrom().item(new ArrayList<>(items.size()));
        for (TypedDurablePayload item : items) {
            acc = acc.chain(list -> fn.apply(item).map(out -> {
                list.add(out);
                return list;
            }));
        }
        return acc;
    }

    private static Uni<List<TypedDurablePayload>> flatMapAllBounded(
        List<TypedDurablePayload> items,
        java.util.function.Function<TypedDurablePayload, Multi<TypedDurablePayload>> fn,
        int maxItems,
        int maxCumulativeBytes,
        String stepId,
        int stepIndex
    ) {
        java.util.concurrent.atomic.AtomicInteger totalItems = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicLong totalBytes = new java.util.concurrent.atomic.AtomicLong();
        Uni<List<TypedDurablePayload>> acc = Uni.createFrom().item(new ArrayList<>());
        for (TypedDurablePayload item : items) {
            acc = acc.chain(list -> fn.apply(item)
                .collect().in(() -> list, (target, emitted) -> {
                    if (totalItems.incrementAndGet() > maxItems) {
                        throw CanonicalFunctionHostSupport.nonRetryable(
                            "Stream step '" + stepId + "' exceeded maximum of " + maxItems + " items",
                            stepIndex, Optional.of(stepId));
                    }
                    long bytes = totalBytes.addAndGet(emitted.payload().length);
                    if (bytes > maxCumulativeBytes) {
                        throw CanonicalFunctionHostSupport.nonRetryable(
                            "Stream step '" + stepId + "' exceeded cumulative payload cap of "
                                + maxCumulativeBytes + " bytes",
                            stepIndex, Optional.of(stepId));
                    }
                    target.add(emitted);
                }));
        }
        return acc;
    }

    private static Uni<Void> recordUsageIfWired(
        CoordinatorStepUsageRecorder recorder,
        TransitionCommandEnvelope command,
        String stepId,
        long workerStartNanos,
        Duration effectiveTimeout,
        long requestPayloadBytes,
        long responsePayloadBytes,
        StepUsageStatus status,
        long finishedItemDelta
    ) {
        if (recorder == null) {
            return Uni.createFrom().voidItem();
        }
        long wallMs = workerStartNanos > 0L
            ? CoordinatorStepUsageRecorder.elapsedWallMs(workerStartNanos, System.nanoTime(), Optional.ofNullable(effectiveTimeout))
            : 0L;
        var input = new CoordinatorStepUsageRecorder.StepObservationInput(
            command.tenantId(),
            command.pipelineId(),
            command.contractVersion(),
            command.releaseVersion(),
            command.executionId(),
            command.currentStepIndex(),
            Optional.ofNullable(stepId),
            command.attempt(),
            command.transitionKey(),
            "polyglot-transition",
            1,
            wallMs,
            java.util.OptionalInt.empty(),
            requestPayloadBytes,
            responsePayloadBytes,
            status,
            finishedItemDelta,
            0L);
        return recorder.recordStep(input).replaceWithVoid();
    }

    private CoordinatorStepUsageRecorder resolveStepUsageRecorder() {
        if (explicitStepUsageRecorder != null) {
            return explicitStepUsageRecorder;
        }
        if (stepUsageRecorders != null && stepUsageRecorders.isResolvable()) {
            return stepUsageRecorders.get();
        }
        return null;
    }

    private int resolveFallbackPayloadCapBytes() {
        if (budgetsConfigs != null && budgetsConfigs.isResolvable()) {
            int configured = budgetsConfigs.get().maxTransitionPayloadBytes();
            return configured > 0 ? configured : DEFAULT_PAYLOAD_CAP_BYTES;
        }
        return DEFAULT_PAYLOAD_CAP_BYTES;
    }

    private ForeignDispatchIntentStore resolveIntentStore() {
        if (explicitIntentStore != null) {
            return explicitIntentStore;
        }
        if (intentStores != null && intentStores.isResolvable()) {
            return intentStores.get();
        }
        if (intentStoreProviders != null && polyglotConfigs != null && polyglotConfigs.isResolvable()) {
            PolyglotRuntimeConfig cfg = polyglotConfigs.get();
            String desired = cfg.dispatchIntentStore();
            for (ForeignDispatchIntentStoreProvider provider : intentStoreProviders) {
                if (desired != null && desired.equalsIgnoreCase(provider.providerName())) {
                    return provider.create(cfg);
                }
            }
        }
        throw new IllegalStateException(
            "ForeignDispatchIntentStore is required for tpf-polyglot-host-v1 direct dispatch");
    }

    private WorkerRestRequestSigner resolveRequestSigner() {
        if (explicitRequestSigner != null) {
            return explicitRequestSigner;
        }
        if (requestSigners != null && requestSigners.isResolvable()) {
            return requestSigners.get();
        }
        return null;
    }

    private QueryStepSupport resolveQueryStepSupport() {
        if (explicitQueryStepSupport != null) {
            return explicitQueryStepSupport;
        }
        if (queryStepSupports != null && queryStepSupports.isResolvable()) {
            return queryStepSupports.get();
        }
        return null;
    }

    private CommandStepSupport resolveCommandStepSupport() {
        if (explicitCommandStepSupport != null) {
            return explicitCommandStepSupport;
        }
        if (commandStepSupports != null && commandStepSupports.isResolvable()) {
            return commandStepSupports.get();
        }
        return null;
    }

    private String resolveSecret(String sharedSecretRef) {
        if (secretResolver == null) {
            throw new IllegalStateException("ControlPlaneSecretResolver is unavailable for polyglot target");
        }
        String resolved = secretResolver.resolve(sharedSecretRef);
        if (resolved == null || resolved.isBlank()) {
            throw new IllegalStateException(
                "Missing signing secret for polyglot target reference " + sharedSecretRef);
        }
        return resolved;
    }

    private boolean allowLoopbackHttp() {
        if (explicitRequestTimeout != null) {
            return explicitAllowLoopbackHttp;
        }
        return orchestratorConfig != null && orchestratorConfig.worker() != null
            && orchestratorConfig.worker().allowLoopbackHttp();
    }

    private Duration requestTimeout() {
        if (explicitRequestTimeout != null) {
            return explicitRequestTimeout;
        }
        if (orchestratorConfig != null && orchestratorConfig.workerRest() != null
            && orchestratorConfig.workerRest().requestTimeout() != null) {
            return orchestratorConfig.workerRest().requestTimeout();
        }
        return Duration.ofSeconds(30);
    }

    private int maxResponseBytes() {
        if (explicitMaxResponseBytes > 0) {
            return explicitMaxResponseBytes;
        }
        return CanonicalFunctionHostSupport.DEFAULT_MAX_RESPONSE_BYTES;
    }

    private HttpClient httpClient(Duration connectTimeout) {
        HttpClient existing = sharedHttpClient;
        if (existing != null) {
            return existing;
        }
        synchronized (this) {
            if (sharedHttpClient == null) {
                sharedHttpClient = CanonicalFunctionHostSupport.newHttpClient(connectTimeout);
            }
            return sharedHttpClient;
        }
    }

    private record ConnectorStepMetadata(
        String bindingName,
        String operation,
        int operationVersion,
        String provider,
        int bindingVersion,
        Map<String, Object> operationConfig
    ) {
        static ConnectorStepMetadata fromStep(PipelineBundleStepDescriptor step) {
            Map<String, Object> map = step.connector();
            if (map == null || map.isEmpty()) {
                throw new IllegalStateException(
                    "Connector step '" + step.authoredName() + "' is missing compiled connector metadata in contract");
            }
            String bindingName = requireText(map.get("bindingName"), "connector.bindingName", step.authoredName());
            String operation = requireText(map.get("operation"), "connector.operation", step.authoredName());
            if (!SAFE_OPERATION_PATTERN.matcher(operation).matches() || operation.contains("..")) {
                throw new IllegalStateException(
                    "Step '" + step.authoredName() + "' has unsafe connector.operation '" + operation + "'");
            }
            String provider = requireText(map.get("provider"), "connector.provider", step.authoredName());
            int operationVersion = parsePositiveInt(map.get("operationVersion"), 1);
            int bindingVersion = parsePositiveInt(map.get("bindingVersion"), 1);
            @SuppressWarnings("unchecked")
            Map<String, Object> opCfg = map.get("operationConfig") instanceof Map<?, ?> m
                ? Map.copyOf((Map<String, Object>) m)
                : Map.of();
            return new ConnectorStepMetadata(bindingName, operation, operationVersion, provider, bindingVersion, opCfg);
        }

        Optional<String> scope() {
            Object raw = operationConfig.get("scope");
            return raw instanceof String s && !s.isBlank() ? Optional.of(s) : Optional.empty();
        }

        private static String requireText(Object value, String field, String stepName) {
            if (!(value instanceof String s) || s.isBlank()) {
                throw new IllegalStateException("Step '" + stepName + "' is missing required " + field);
            }
            return s.trim();
        }

        private static int parsePositiveInt(Object value, int defaultValue) {
            if (value instanceof Number n) {
                int parsed = n.intValue();
                return parsed > 0 ? parsed : defaultValue;
            }
            if (value instanceof String s && !s.isBlank()) {
                int parsed = Integer.parseInt(s.trim());
                return parsed > 0 ? parsed : defaultValue;
            }
            return defaultValue;
        }
    }

    private static Map<String, String> extractDefinitionFingerprints(PipelineContractDescriptor contract) {
        Map<String, String> fps = new LinkedHashMap<>();
        for (Map.Entry<String, Map<String, Object>> entry : contract.canonicalTypes().entrySet()) {
            Object raw = entry.getValue().get("definitionFingerprint");
            if (raw instanceof String s && !s.isBlank()) {
                fps.put(entry.getKey(), s);
            }
        }
        return fps;
    }

    private static String requireFingerprint(Map<String, String> fps, String typeId, String stepName) {
        String fp = fps.get(typeId);
        if (fp == null || fp.isBlank()) {
            throw new IllegalStateException(
                "Canonical type '" + typeId + "' referenced by step '" + stepName
                    + "' is missing definitionFingerprint");
        }
        return fp;
    }

    private static String normalizeCardinality(String raw) {
        if (raw == null || raw.isBlank()) {
            return "ONE_TO_ONE";
        }
        return switch (raw.trim().toUpperCase(Locale.ROOT)) {
            case "ONE_TO_ONE", "UNARY", "SIDE_EFFECT" -> "ONE_TO_ONE";
            case "ONE_TO_MANY", "EXPANSION" -> "ONE_TO_MANY";
            case "MANY_TO_ONE", "REDUCTION" -> "MANY_TO_ONE";
            case "MANY_TO_MANY" -> "MANY_TO_MANY";
            default -> raw.trim().toUpperCase(Locale.ROOT);
        };
    }

    private static String toKebabCase(String raw) {
        String spaced = raw.replaceAll("([a-z0-9])([A-Z])", "$1-$2")
            .replaceAll("[^a-zA-Z0-9]+", "-")
            .toLowerCase(Locale.ROOT);
        String trimmed = spaced.replaceAll("^-+|-+$", "");
        return trimmed.isEmpty() ? "step" : trimmed;
    }
}
