package org.pipelineframework.orchestrator;

import java.net.URI;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import io.smallrye.mutiny.Uni;
import org.pipelineframework.invocation.TransportBoundaryDescriptor;
import org.pipelineframework.invocation.TransportBoundaryInvocation;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptorLoader;
import org.pipelineframework.orchestrator.release.PipelineReleaseArtifactDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseEntryBinding;
import org.pipelineframework.orchestrator.release.PipelineReleaseRecord;
import org.pipelineframework.orchestrator.release.PipelineReleaseRegistry;
import org.pipelineframework.orchestrator.worker.*;

/** Environment-owned REST bindings shared by admission checks and command-time routing. */
@ApplicationScoped
public class RegisteredRestWorkerTargets implements PipelineTransitionWorker, TransportBoundaryInvocation {
    private static final TransportBoundaryDescriptor DEFAULT_BOUNDARY =
        new TransportBoundaryDescriptor("rest", "transition-worker.execute");
    private static final org.jboss.logging.Logger LOG = org.jboss.logging.Logger.getLogger(RegisteredRestWorkerTargets.class);
    static final long RELEASE_CACHE_TTL_NANOS = Duration.ofMinutes(5).toNanos();
    static final long VERIFIED_TARGET_TTL_NANOS = Duration.ofMinutes(5).toNanos();
    private static final int MAX_CACHE_ENTRIES = 512;

    @Inject PipelineOrchestratorConfig config;
    @Inject jakarta.enterprise.inject.Instance<ExecutionStateStore> executionStores;
    @Inject PipelineReleaseRegistry releases;
    @Inject PipelineWorkerRegistry workers;
    @Inject RestPipelineTransitionWorker rest;
    @Inject PipelineContractDescriptorLoader contractLoader;
    @Inject jakarta.enterprise.inject.Instance<RestWorkerBindingVerifier> bindingVerifier;
    @Inject jakarta.enterprise.inject.Instance<PolyglotDirectTransitionDispatcher> polyglotDispatchers;

    @Inject jakarta.enterprise.inject.Instance<RegisteredRestWorkerTargetSource> targetSources;
    private volatile Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig> validatedSnapshot;
    LongSupplier clock = System::nanoTime;
    private final ConcurrentMap<ReleaseCacheKey, CachedRelease> releaseCache = new ConcurrentHashMap<>();
    private final ConcurrentMap<VerifiedPinnedTargetKey, VerifiedPinnedTarget> verifiedTargets = new ConcurrentHashMap<>();

    @Override
    public TransportBoundaryDescriptor transportBoundary() {
        return rest != null ? rest.transportBoundary() : DEFAULT_BOUNDARY;
    }

    public static boolean enabled(PipelineOrchestratorConfig config) {
        return Optional.ofNullable(config).map(PipelineOrchestratorConfig::worker)
            .map(PipelineOrchestratorConfig.WorkerConfig::targetingMode)
            .filter("registered-rest"::equals).isPresent();
    }

    public void validateConfiguration() {
        String mode = Optional.ofNullable(config.worker().targetingMode()).orElse("legacy");
        if (!Set.of("legacy", "registered-rest").contains(mode)) {
            throw new IllegalArgumentException("Unsupported worker targeting mode");
        }
        if (!enabled(config)) return;
        if (config.workerRest().isEnabled() || config.workerGrpc().isEnabled() || config.workerSqs().isEnabled()) {
            throw new IllegalArgumentException("Registered REST targeting cannot be combined with fixed remote targets");
        }
        if (!RestTransitionWorkerProtocol.EXECUTE_PATH.equals(config.workerRest().path())
            || !RestTransitionWorkerProtocol.CAPABILITIES_PATH.equals(config.workerRest().capabilitiesPath())) {
            throw new IllegalArgumentException("Registered REST targeting requires native worker routes");
        }
        if (targetSource().isPresent() && !config.worker().targets().isEmpty()) {
            throw new IllegalArgumentException("A registered worker source cannot be combined with configured targets");
        }
        validateTargets(config.worker().targets());
    }

    private Optional<RegisteredRestWorkerTargetSource> targetSource() {
        if (targetSources == null || targetSources.isUnsatisfied()) return Optional.empty();
        return Optional.of(targetSources.get()).filter(RegisteredRestWorkerTargetSource::enabled);
    }

    private Uni<Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig>> targets() {
        return Uni.createFrom().deferred(() -> {
            validateConfiguration();
            return targetSource().map(source -> source.snapshot().invoke(this::validateSnapshotOnce))
                .orElseGet(() -> Uni.createFrom().item(config.worker().targets()));
        });
    }

    private Uni<Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig>> refreshTargets() {
        return Uni.createFrom().deferred(() -> {
            validateConfiguration();
            return targetSource().map(source -> source.refreshSnapshot().invoke(this::validateSnapshotOnce))
                .orElseGet(() -> Uni.createFrom().item(config.worker().targets()));
        });
    }

    private void validateSnapshotOnce(Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig> snapshot) {
        if (snapshot != validatedSnapshot) {
            validateTargets(snapshot);
            validatedSnapshot = snapshot;
        }
    }

    private Uni<Void> prepareCredential(String reference) {
        return targetSource().map(source -> source.prepareCredential(reference))
            .orElseGet(() -> Uni.createFrom().voidItem());
    }

    private void validateTargets(Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig> targets) {
        Set<List<String>> keys = new HashSet<>();
        for (var target : targets.values()) {
            List<String> key = List.of(text(target.tenantId()), text(target.pipelineId()), text(target.workerId()));
            if (!keys.add(key)) throw new IllegalArgumentException("Duplicate scoped registered worker binding");
            text(target.contractVersion()); text(target.releaseVersion()); text(target.artifactId());
            text(target.artifactDigest()); text(target.sharedSecretRef());
            if (serializedCoordination()) text(target.entryId().orElseThrow(() ->
                new IllegalArgumentException("Serialized coordination requires a declared Release entry")));
            if (!"rest".equals(target.protocol())) throw new IllegalArgumentException("Registered targeting supports REST only");
            String wp = workerProtocolOf(target);
            if (!org.pipelineframework.orchestrator.release.PipelineReleaseDeployment.isAllowedWorkerProtocol(wp)) {
                throw new IllegalArgumentException("Unsupported registered worker-protocol: " + wp);
            }
            Optional<String> connEndpoint = connectorEndpointOf(target);
            Optional<String> connSecretRef = connectorSharedSecretRefOf(target);
            if (connEndpoint.isPresent() != connSecretRef.isPresent()) {
                throw new IllegalArgumentException("connector-endpoint and connector-shared-secret-ref must be paired");
            }
            if (connEndpoint.isPresent()) {
                if (!org.pipelineframework.orchestrator.release.PipelineReleaseDeployment.WORKER_PROTOCOL_POLYGLOT_HOST_V1.equals(wp)) {
                    throw new IllegalArgumentException("connector-endpoint requires worker-protocol=tpf-polyglot-host-v1");
                }
                endpoint(connEndpoint.orElseThrow());
            }
            endpoint(target.endpoint());
        }
    }

    private static String workerProtocolOf(PipelineOrchestratorConfig.RegisteredRestTargetConfig target) {
        String protocol = target.workerProtocol();
        return protocol == null || protocol.isBlank()
            ? org.pipelineframework.orchestrator.release.PipelineReleaseDeployment.WORKER_PROTOCOL_REST_V1
            : protocol;
    }

    private static Optional<String> connectorEndpointOf(PipelineOrchestratorConfig.RegisteredRestTargetConfig target) {
        Optional<String> endpoint = target.connectorEndpoint();
        return endpoint == null ? Optional.empty() : endpoint;
    }

    private static Optional<String> connectorSharedSecretRefOf(PipelineOrchestratorConfig.RegisteredRestTargetConfig target) {
        Optional<String> ref = target.connectorSharedSecretRef();
        return ref == null ? Optional.empty() : ref;
    }

    private static String text(String value) {
        if (value == null || value.isBlank() || !value.equals(value.trim())) {
            throw new IllegalArgumentException("Registered worker binding fields must be nonblank canonical values");
        }
        return value;
    }

    private URI endpoint(String value) {
        return normalizeOrigin(value, config.worker().allowLoopbackHttp());
    }

    /** Validates and canonicalizes a registered worker origin. */
    public static URI normalizeOrigin(String value, boolean allowLoopbackHttp) {
        URI uri;
        try { uri = URI.create(value).normalize(); }
        catch (IllegalArgumentException failure) { throw new IllegalArgumentException("Invalid registered worker endpoint"); }
        boolean loopback = Set.of("127.0.0.1", "[::1]", "::1").contains(Optional.ofNullable(uri.getHost()).orElse(""));
        boolean secure = "https".equalsIgnoreCase(uri.getScheme());
        boolean local = "http".equalsIgnoreCase(uri.getScheme()) && loopback && allowLoopbackHttp;
        if ((!secure && !local) || uri.getHost() == null || uri.getUserInfo() != null
            || uri.getQuery() != null || uri.getFragment() != null
            || (!uri.getPath().isEmpty() && !"/".equals(uri.getPath()))) {
            throw new IllegalArgumentException("Registered worker endpoint must be a trusted HTTPS origin or explicit loopback HTTP origin");
        }
        String host = uri.getHost().toLowerCase(java.util.Locale.ROOT);
        int port = uri.getPort() < 0 ? (secure ? 443 : 80) : uri.getPort();
        if (port < 1 || port > 65535) throw new IllegalArgumentException("Invalid registered worker endpoint port");
        return URI.create(uri.getScheme().toLowerCase(java.util.Locale.ROOT) + "://" + host + ":" + port);
    }

    public void validateRegistration(PipelineWorkerRegistration registration) {
        if (!enabled(config)) return;
        validateConfiguration();
        requireRegistration(config.worker().targets(), registration);
    }

    public Uni<Void> verifyRegistration(PipelineWorkerRegistration registration) {
        if (!enabled(config)) return Uni.createFrom().voidItem();
        return targets().chain(snapshot -> {
            if (matchesRegistration(snapshot, registration)) {
                return Uni.createFrom().voidItem();
            }
            if (targetSource().isPresent()) {
                return refreshTargets().invoke(refreshed -> {
                    if (refreshed == snapshot || !matchesRegistration(refreshed, registration)) {
                        throw new IllegalArgumentException("Worker registration does not match a server-owned target binding");
                    }
                }).replaceWithVoid();
            }
            return Uni.createFrom().failure(
                new IllegalArgumentException("Worker registration does not match a server-owned target binding"));
        });
    }

    private void requireRegistration(Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig> snapshot,
                                     PipelineWorkerRegistration registration) {
        if (!matchesRegistration(snapshot, registration)) {
            throw new IllegalArgumentException("Worker registration does not match a server-owned target binding");
        }
    }

    private boolean matchesRegistration(Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig> snapshot,
                                        PipelineWorkerRegistration registration) {
        return snapshot.values().stream().anyMatch(target ->
            target.tenantId().equals(registration.tenantId()) && target.pipelineId().equals(registration.pipelineId())
                && target.workerId().equals(registration.workerId()) && target.contractVersion().equals(registration.contractVersion())
                && target.releaseVersion().equals(registration.releaseVersion()) && target.protocol().equals(registration.protocol())
                && target.artifactId().equals(registration.artifactId()) && target.artifactDigest().equals(registration.artifactDigest())
                && endpoint(target.endpoint()).equals(endpoint(registration.endpoint())));
    }

    public Uni<PipelineWorkerAvailabilityResult> check(PipelineWorkerAvailabilityRequest request) {
        return resolve(request, Optional.empty(), false)
            .map(selected -> PipelineWorkerAvailabilityResult.available("rest", selected.capability()))
            .onFailure().recoverWithItem(failure -> PipelineWorkerAvailabilityResult.unavailable("rest", "No verified registered REST worker available"));
    }

    public Uni<Boolean> checkPinned(PipelineWorkerAvailabilityRequest request, ExecutionDispatchPin pin) {
        if (!enabled(config) || !serializedCoordination()) return Uni.createFrom().item(false);
        return resolve(request, Optional.of(pin), false).replaceWith(true).onFailure().recoverWithItem(false);
    }

    @Override public String providerName() { return "rest"; }

    /**
     * Returns the deployment-owned {@code memory-mb} for the pinned or matching REST worker target
     * from the already-loaded target snapshot without performing extra remote I/O.
     *
     * @param record execution record
     * @return configured worker memory in MB when declared on the matched target
     */
    public java.util.OptionalInt declaredMemoryMb(ExecutionRecord<?, ?> record) {
        if (record == null) {
            return java.util.OptionalInt.empty();
        }
        Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig> snapshot = validatedSnapshot;
        if ((snapshot == null || snapshot.isEmpty()) && config != null && config.worker() != null) {
            snapshot = config.worker().targets();
        }
        if (snapshot == null || snapshot.isEmpty()) {
            return java.util.OptionalInt.empty();
        }
        Optional<ExecutionDispatchPin> pin = record.dispatchPin();
        for (PipelineOrchestratorConfig.RegisteredRestTargetConfig target : snapshot.values()) {
            if (target == null) {
                continue;
            }
            if (pin.isPresent()) {
                String pinnedEntryId = pin.get().entryId();
                if (pinnedEntryId != null && !pinnedEntryId.isBlank()
                    && (target.entryId().isEmpty() || !pinnedEntryId.equals(target.entryId().get()))) {
                    continue;
                }
            }
            if (record.tenantId().equals(target.tenantId())
                && record.pipelineId().equals(target.pipelineId())
                && record.contractVersion().equals(target.contractVersion())
                && record.releaseVersion().equals(target.releaseVersion())) {
                Optional<Integer> mem = target.memoryMb();
                if (mem != null && mem.isPresent() && mem.get() > 0) {
                    return java.util.OptionalInt.of(mem.get());
                }
            }
        }
        return java.util.OptionalInt.empty();
    }

    @Override public Uni<TransitionResultEnvelope> executeTransition(TransitionCommandEnvelope command) {
        return executeTransition(command, null);
    }

    /**
     * Resolves the pinned REST worker target, passes {@code onWorkerDispatchStart} into
     * {@link RestPipelineTransitionWorker} so it runs immediately before {@code sendAsync()}
     * (excluding coordinator target discovery/probing, policy resolution, and request signing from
     * worker wall-time measurement), and evicts cached target and binding verifier state on
     * transport/auth failures.
     */
    public Uni<TransitionResultEnvelope> executeTransition(
        TransitionCommandEnvelope command,
        Runnable onWorkerDispatchStart) {
        var request = new PipelineWorkerAvailabilityRequest(command.tenantId(), command.pipelineId(),
            command.contractVersion(), command.releaseVersion(), "", "");
        // Never recover an execution failure by dispatching to another replica: the remote outcome may be unknown.
        // Capability encodings describe the wire envelope, not the command's encoded application payload.
        return resolveExecution(request, command.executionId()).chain(selected -> {
            if (org.pipelineframework.orchestrator.release.PipelineReleaseDeployment.WORKER_PROTOCOL_POLYGLOT_HOST_V1
                .equals(workerProtocolOf(selected.target()))) {
                if (polyglotDispatchers == null || polyglotDispatchers.isUnsatisfied()) {
                    return Uni.createFrom().failure(new IllegalStateException(
                        "PolyglotDirectTransitionDispatcher is required for worker-protocol=tpf-polyglot-host-v1"));
                }
                return releases.get(command.tenantId(), command.pipelineId(), command.releaseVersion())
                    .map(opt -> opt.orElseThrow(() -> new IllegalStateException("Pinned Release is unavailable")))
                    .chain(release -> polyglotDispatchers.get().executeTransition(
                        command,
                        release,
                        endpoint(selected.target().endpoint()),
                        selected.target().sharedSecretRef(),
                        connectorEndpointOf(selected.target()).map(this::endpoint),
                        connectorSharedSecretRefOf(selected.target()),
                        onWorkerDispatchStart))
                    .onFailure().invoke(failure -> invalidateVerifiedTarget(selected.cacheKey(), selected.binding()));
            }
            return rest.executeTransition(
                    command,
                    endpoint(selected.target().endpoint()),
                    selected.target().sharedSecretRef(),
                    onWorkerDispatchStart)
                .onFailure().invoke(failure -> invalidateVerifiedTarget(selected.cacheKey(), selected.binding()));
        });
    }

    /** Uses the same scoped Release/worker binding for pure typed Await operations. */
    public Uni<org.pipelineframework.awaitable.AwaitValueOperationResult> executeAwaitValueOperation(
        org.pipelineframework.awaitable.AwaitValueOperationRequest operation) {
        var request = new PipelineWorkerAvailabilityRequest(operation.tenantId(), operation.pipelineId(),
            operation.contractVersion(), operation.releaseVersion(), "", "");
        return resolveExecution(request, operation.executionId()).chain(selected -> {
            if (org.pipelineframework.orchestrator.release.PipelineReleaseDeployment.WORKER_PROTOCOL_POLYGLOT_HOST_V1
                .equals(workerProtocolOf(selected.target()))) {
                return Uni.createFrom().failure(new UnsupportedOperationException(
                    "Pure worker Await value operations are unsupported for worker-protocol=tpf-polyglot-host-v1"));
            }
            return rest.executeAwaitValueOperation(operation,
                    endpoint(selected.target().endpoint()), selected.target().sharedSecretRef())
                .onFailure().invoke(failure -> invalidateVerifiedTarget(selected.cacheKey(), selected.binding()));
        });
    }

    private void invalidateVerifiedTarget(
        Optional<VerifiedPinnedTargetKey> cacheKey,
        Optional<PipelineReleaseEntryBinding> binding) {
        cacheKey.ifPresent(verifiedTargets::remove);
        if (bindingVerifier != null && !bindingVerifier.isUnsatisfied()) {
            binding.ifPresent(b -> bindingVerifier.get().invalidate(b));
        }
    }

    private boolean serializedCoordination() {
        return config.controlPlane() != null && config.controlPlane().payloadMaterialization()
            == PipelineOrchestratorConfig.ControlPlaneConfig.PayloadMaterialization.SERIALIZED;
    }

    private Uni<Selection> resolveExecution(PipelineWorkerAvailabilityRequest request, String executionId) {
        if (!serializedCoordination()) return resolve(request, Optional.empty(), false);
        return executions().getExecution(request.tenantId(), executionId).chain(found -> {
            var execution = found.orElseThrow(() -> new IllegalStateException("Pinned execution is unavailable"));
            if (!executionId.equals(execution.executionId()) || !request.tenantId().equals(execution.tenantId()) || !request.pipelineId().equals(execution.pipelineId())
                || !request.contractVersion().equals(execution.contractVersion())
                || !request.releaseVersion().equals(execution.releaseVersion())) {
                throw new IllegalStateException("Worker request differs from execution pin");
            }
            return resolve(request, Optional.of(execution.dispatchPin().orElseThrow(() ->
                new IllegalStateException("Execution has no retained dispatch pin"))), true);
        });
    }

    public Uni<ExecutionCreateCommand> pinAdmission(ExecutionCreateCommand command) {
        if (!enabled(config) || !serializedCoordination()) return Uni.createFrom().item(command);
        var request = new PipelineWorkerAvailabilityRequest(command.tenantId(), command.pipelineId(),
            command.contractVersion(), command.releaseVersion(), "", "");
        return resolve(request, Optional.empty(), true).chain(selected -> {
            Uni<PipelineReleaseEntryBinding> bindingUni = selected.binding()
                .map(binding -> Uni.createFrom().item(binding))
                .orElseGet(() -> releases.get(command.tenantId(), command.pipelineId(), command.releaseVersion())
                    .chain(release -> retainedBinding(release.orElseThrow(), selected.target())));
            return bindingUni.map(binding ->
                new ExecutionCreateCommand(command.tenantId(), command.executionKey(), command.pipelineId(),
                    command.contractVersion(), command.releaseVersion(), command.inputPayload(), command.resultShape(),
                    command.inputCanonicalTypeId(), command.initialStepIndex(), command.pagingState(),
                    command.nowEpochMs(), command.ttlEpochS(), Optional.of(new ExecutionDispatchPin(
                        binding.entryId(), binding.deploymentOperationId()))));
        });
    }

    /** Resolves caller credentials from the execution's retained entry; scope values never authenticate themselves. */
    public Uni<String> lifecycleCredentialRef(org.pipelineframework.awaitable.AwaitTransitionScope scope,
        String workerId, String entryId) {
        return lifecycleCredentialRef(scope, workerId, entryId, true);
    }

    public Uni<String> lifecycleReportCredentialRef(org.pipelineframework.awaitable.AwaitTransitionScope scope,
        String workerId, String entryId) {
        return lifecycleCredentialRef(scope, workerId, entryId, false);
    }

    private Uni<String> lifecycleCredentialRef(org.pipelineframework.awaitable.AwaitTransitionScope scope,
        String workerId, String entryId, boolean requireHealthyWorker) {
        return Uni.createFrom().deferred(() -> {
            if (!enabled(config) || !serializedCoordination()) {
                throw new IllegalStateException("Remote Await authority is not enabled");
            }
            return targets().chain(snapshot -> executions().getExecution(scope.tenantId(), scope.executionId()).chain(found -> {
                var execution = found.orElseThrow(() -> new IllegalStateException("Pinned execution is unavailable"));
                if (!scope.executionId().equals(execution.executionId()) || !scope.tenantId().equals(execution.tenantId()) || !scope.pipelineId().equals(execution.pipelineId())
                    || !scope.contractVersion().equals(execution.contractVersion())
                    || !scope.releaseVersion().equals(execution.releaseVersion())) {
                    throw new IllegalStateException("Await caller differs from pinned execution");
                }
                var pin = execution.dispatchPin().orElseThrow(() -> new IllegalStateException("Execution dispatch pin is absent"));
                if (!pin.entryId().equals(entryId)) throw new IllegalStateException("Await caller entry differs from execution pin");
                var candidates = lifecycleCandidates(snapshot, scope, workerId, entryId);
                Uni<List<PipelineOrchestratorConfig.RegisteredRestTargetConfig>> resolvedCandidates =
                    candidates.isEmpty() && targetSource().isPresent()
                        ? refreshTargets().map(refreshed -> refreshed == snapshot
                            ? candidates
                            : lifecycleCandidates(refreshed, scope, workerId, entryId))
                        : Uni.createFrom().item(candidates);
                return resolvedCandidates.chain(matched -> {
                    if (matched.size() != 1) throw new IllegalStateException("Await caller has no unique pinned worker binding");
                    var target = matched.getFirst();
                    return releases.get(scope.tenantId(), scope.pipelineId(), scope.releaseVersion())
                        .chain(release -> retainedBinding(release.orElseThrow(), target)).chain(binding -> {
                            if (!pin.deploymentOperationId().equals(binding.deploymentOperationId())) {
                                throw new IllegalStateException("Await caller binding differs from execution revision");
                            }
                            String reference = binding.dispatchBinding().orElseThrow().credentialRef();
                            if (!requireHealthyWorker) return prepareCredential(reference).replaceWith(reference);
                            return workers.list(scope.tenantId(), scope.pipelineId(), System.currentTimeMillis(),
                                PipelineReleaseRuntimeBeans.workerStaleAfter(config)).chain(records -> {
                                    if (records.stream().noneMatch(record -> eligibleRecord(record, target))) {
                                        throw new IllegalStateException("Await caller worker is unavailable");
                                    }
                                    // The lifecycle endpoint authenticates the caller with this exact credential.
                                    return prepareCredential(reference).replaceWith(reference);
                                });
                        });
                });
            }));
        });
    }

    private List<PipelineOrchestratorConfig.RegisteredRestTargetConfig> lifecycleCandidates(
        Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig> snapshot,
        org.pipelineframework.awaitable.AwaitTransitionScope scope,
        String workerId,
        String entryId) {
        return snapshot.values().stream().filter(target ->
            scope.tenantId().equals(target.tenantId()) && scope.pipelineId().equals(target.pipelineId())
                && scope.contractVersion().equals(target.contractVersion()) && scope.releaseVersion().equals(target.releaseVersion())
                && workerId.equals(target.workerId()) && target.entryId().filter(entryId::equals).isPresent()).toList();
    }

    /** Server-verified worker identity derived strictly from registered target bindings. */
    public record AuthenticatedCommandWorker(
        String tenantId,
        String pipelineId,
        String contractVersion,
        String releaseVersion,
        String workerId,
        String entryId,
        String credentialRef
    ) {
        public AuthenticatedCommandWorker {
            tenantId = text(tenantId);
            pipelineId = text(pipelineId);
            contractVersion = text(contractVersion);
            releaseVersion = text(releaseVersion);
            workerId = text(workerId);
            entryId = text(entryId);
            credentialRef = text(credentialRef);
        }
    }

    /**
     * Resolves and verifies a registered REST worker solely from its server-owned target and retained
     * release binding. Derives tenant and release scope exclusively server-side.
     */
    public Uni<AuthenticatedCommandWorker> commandEffectAuthority(
        String workerId,
        String entryId,
        boolean requireHealthyWorker
    ) {
        return commandEffectAuthority(workerId, entryId, Optional.empty(), requireHealthyWorker);
    }

    /**
     * Resolves and verifies a registered REST worker from its server-owned target and retained
     * release binding. When multiple tenants happen to reuse a templated {@code (workerId, entryId)}
     * pair, an optional caller tenant hint narrows candidate selection before HMAC verification
     * against that candidate's retained credential; any remaining ambiguity fails closed.
     */
    public Uni<AuthenticatedCommandWorker> commandEffectAuthority(
        String workerId,
        String entryId,
        Optional<String> tenantHint,
        boolean requireHealthyWorker
    ) {
        return Uni.createFrom().deferred(() -> {
            if (!enabled(config) || !serializedCoordination()) {
                throw new IllegalStateException("Remote Command effect authority is not enabled");
            }
            String canonicalWorkerId = text(workerId);
            String canonicalEntryId = text(entryId);
            Optional<String> canonicalTenantHint = tenantHint == null ? Optional.empty()
                : tenantHint.filter(v -> v != null && !v.isBlank() && v.equals(v.trim()));
            return targets().chain(snapshot -> {
                var candidates = commandEffectCandidates(snapshot, canonicalWorkerId, canonicalEntryId, canonicalTenantHint);
                boolean needsRefresh = candidates.isEmpty()
                    || (candidates.size() == 1 && canonicalTenantHint.isPresent()
                        && !canonicalTenantHint.orElseThrow().equals(candidates.getFirst().tenantId()));
                Uni<List<PipelineOrchestratorConfig.RegisteredRestTargetConfig>> resolvedCandidates =
                    needsRefresh && targetSource().isPresent()
                        ? refreshTargets().map(refreshed -> refreshed == snapshot
                            ? candidates
                            : commandEffectCandidates(refreshed, canonicalWorkerId, canonicalEntryId, canonicalTenantHint))
                        : Uni.createFrom().item(candidates);
                return resolvedCandidates.chain(matched -> {
                    if (matched.size() != 1) {
                        throw new IllegalStateException("Command effect caller has no unique pinned worker binding");
                    }
                    var target = matched.getFirst();
                    return releases.get(target.tenantId(), target.pipelineId(), target.releaseVersion())
                        .chain(release -> retainedBinding(release.orElseThrow(), target))
                        .chain(binding -> {
                            String reference = binding.dispatchBinding().orElseThrow().credentialRef();
                            var authenticated = new AuthenticatedCommandWorker(
                                target.tenantId(),
                                target.pipelineId(),
                                target.contractVersion(),
                                target.releaseVersion(),
                                target.workerId(),
                                canonicalEntryId,
                                reference);
                            if (!requireHealthyWorker) {
                                return prepareCredential(reference).replaceWith(authenticated);
                            }
                            return workers.list(target.tenantId(), target.pipelineId(), System.currentTimeMillis(),
                                    PipelineReleaseRuntimeBeans.workerStaleAfter(config))
                                .chain(records -> {
                                    if (records.stream().noneMatch(record -> eligibleRecord(record, target))) {
                                        throw new IllegalStateException("Command effect caller worker is unavailable");
                                    }
                                    return prepareCredential(reference).replaceWith(authenticated);
                                });
                        });
                });
            });
        });
    }

    private List<PipelineOrchestratorConfig.RegisteredRestTargetConfig> commandEffectCandidates(
        Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig> snapshot,
        String canonicalWorkerId,
        String canonicalEntryId,
        Optional<String> canonicalTenantHint) {
        var candidates = snapshot.values().stream()
            .filter(target -> canonicalWorkerId.equals(target.workerId())
                && target.entryId().filter(canonicalEntryId::equals).isPresent())
            .toList();
        if (candidates.size() > 1 && canonicalTenantHint.isPresent()) {
            String hint = canonicalTenantHint.orElseThrow();
            candidates = candidates.stream()
                .filter(target -> hint.equals(target.tenantId()))
                .toList();
        }
        return candidates;
    }

    private ExecutionStateStore executions() {
        return executionStores.stream().filter(store -> store.providerName().equalsIgnoreCase(config.stateProvider()))
            .max(java.util.Comparator.comparingInt(ExecutionStateStore::priority)).orElseThrow();
    }

    private Uni<ValidatedRelease> loadValidatedRelease(PipelineWorkerAvailabilityRequest request) {
        if (serializedCoordination()) {
            var cacheKey = new ReleaseCacheKey(request.tenantId(), request.pipelineId(), request.releaseVersion());
            CachedRelease cached = releaseCache.get(cacheKey);
            if (cached != null && clock.getAsLong() - cached.loadedAtNanos() < RELEASE_CACHE_TTL_NANOS) {
                verifyRequestMatchesRelease(request, cached.validated().release());
                return Uni.createFrom().item(cached.validated());
            }
            return releases.get(request.tenantId(), request.pipelineId(), request.releaseVersion()).map(optional -> {
                ValidatedRelease validated = validateRelease(request, optional);
                if (releaseCache.size() >= MAX_CACHE_ENTRIES) {
                    releaseCache.clear();
                }
                releaseCache.put(cacheKey, new CachedRelease(validated, clock.getAsLong()));
                return validated;
            });
        }
        return releases.get(request.tenantId(), request.pipelineId(), request.releaseVersion())
            .map(optional -> validateRelease(request, optional));
    }

    private ValidatedRelease validateRelease(
        PipelineWorkerAvailabilityRequest request,
        Optional<PipelineReleaseRecord> optional) {
        PipelineReleaseRecord release = optional.orElseThrow(() -> new IllegalArgumentException("Pinned Release is unavailable"));
        verifyRequestMatchesRelease(request, release);
        validateCompiledContract(release);
        PipelineReleaseArtifactDescriptor runnable = wholeBundle(release);
        boolean requiresAwait = serializedCoordination()
            && release.contract().steps().stream().anyMatch(step -> !step.deferredCompletion().isEmpty());
        boolean requiresCommand = release.contract().steps().stream()
            .anyMatch(step -> "command".equals(step.kind()));
        return new ValidatedRelease(release, runnable, new RequiredCapabilities(requiresAwait, requiresCommand));
    }

    private static void verifyRequestMatchesRelease(
        PipelineWorkerAvailabilityRequest request,
        PipelineReleaseRecord release) {
        if (!release.tenantId().equals(request.tenantId()) || !release.pipelineId().equals(request.pipelineId())
            || !release.releaseVersion().equals(request.releaseVersion())
            || !release.contractVersion().equals(request.contractVersion())) {
            throw new IllegalArgumentException("Pinned execution identity does not match Release");
        }
        // Admission callers may identify the Compiled Truth carrier, which need not be the runnable artifact.
        if ((!request.artifactId().isBlank() || !request.artifactDigest().isBlank())
            && release.descriptor().artifacts().stream().noneMatch(artifact ->
            artifact.artifactId().equals(request.artifactId()) && artifact.digest().equals(request.artifactDigest()))) {
            throw new IllegalArgumentException("Requested artifact is not part of pinned Release");
        }
    }

    private Uni<Selection> resolve(
        PipelineWorkerAvailabilityRequest request,
        Optional<ExecutionDispatchPin> pin,
        boolean allowVerifiedCache) {
        return targets().chain(snapshot ->
            loadValidatedRelease(request).chain(validated ->
                workers.list(request.tenantId(), request.pipelineId(), System.currentTimeMillis(),
                    PipelineReleaseRuntimeBeans.workerStaleAfter(config)).chain(records -> {
                        var eligible = filterEligibleTargets(snapshot, request, validated.runnable(), pin, records);
                        if (eligible.isEmpty() && targetSource().isPresent()) {
                            return refreshTargets().chain(refreshed -> {
                                var refreshedEligible = refreshed == snapshot
                                    ? eligible
                                    : filterEligibleTargets(refreshed, request, validated.runnable(), pin, records);
                                return probe(validated, refreshedEligible, 0, pin, allowVerifiedCache);
                            });
                        }
                        return probe(validated, eligible, 0, pin, allowVerifiedCache);
                    })));
    }

    private List<PipelineOrchestratorConfig.RegisteredRestTargetConfig> filterEligibleTargets(
        Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig> snapshot,
        PipelineWorkerAvailabilityRequest request,
        PipelineReleaseArtifactDescriptor runnable,
        Optional<ExecutionDispatchPin> pin,
        List<PipelineWorkerRecord> records) {
        return snapshot.entrySet().stream().sorted(Map.Entry.comparingByKey())
            .map(Map.Entry::getValue)
            .filter(target -> target.tenantId().equals(request.tenantId())
                && target.pipelineId().equals(request.pipelineId())
                && target.contractVersion().equals(request.contractVersion())
                && target.releaseVersion().equals(request.releaseVersion())
                && target.artifactId().equals(runnable.artifactId())
                && target.artifactDigest().equals(runnable.digest()))
            .filter(target -> pin.isEmpty() || target.entryId().filter(pin.orElseThrow().entryId()::equals).isPresent())
            .filter(target -> records.stream().anyMatch(record -> eligibleRecord(record, target)))
            .toList();
    }

    private Uni<PipelineReleaseEntryBinding> retainedBinding(
        PipelineReleaseRecord release, PipelineOrchestratorConfig.RegisteredRestTargetConfig target) {
        String entryId = target.entryId().orElseThrow(() ->
            new IllegalStateException("Pinned dispatch entry is unavailable"));
        return releases.getEntryBinding(release.tenantId(), release.pipelineId(), release.contractVersion(),
            release.releaseVersion(), entryId).map(found -> {
                var binding = found.orElseThrow(() -> new IllegalStateException("Pinned dispatch binding is unavailable"));
                binding.requireRelease(release);
                var dispatch = binding.dispatchBinding().orElseThrow(() ->
                    new IllegalStateException("Pinned entry has no dispatch binding"));
                if (!entryId.equals(binding.entryId()) || !target.artifactId().equals(binding.artifactId())
                    || !target.artifactDigest().equals(binding.artifactDigest())
                    || !target.protocol().equals(dispatch.protocol()) || !target.workerId().equals(dispatch.workerId())
                    || !target.sharedSecretRef().equals(dispatch.credentialRef())
                    || !endpoint(target.endpoint()).equals(endpoint(dispatch.endpoint()))) {
                    throw new IllegalStateException("Configured worker differs from retained dispatch binding");
                }
                return binding;
            }).chain(binding -> bindingVerifier == null || bindingVerifier.isUnsatisfied()
                ? Uni.createFrom().item(binding)
                : bindingVerifier.get().verify(binding).replaceWith(binding));
    }

    /** Guard coordination paths before any local terminal materialization shortcut. */
    public Uni<Void> validateExecutionPin(ExecutionRecord<?, ?> execution) {
        return releases.get(execution.tenantId(), execution.pipelineId(), execution.releaseVersion()).invoke(optional -> {
            var release = optional.orElseThrow(() -> new IllegalStateException("Pinned Release is unavailable"));
            if (!release.tenantId().equals(execution.tenantId()) || !release.pipelineId().equals(execution.pipelineId())
                || !release.releaseVersion().equals(execution.releaseVersion())
                || !release.contractVersion().equals(execution.contractVersion())) {
                throw new IllegalStateException("Pinned execution identity does not match Release");
            }
            validateCompiledContract(release);
            wholeBundle(release);
        }).replaceWithVoid();
    }

    private void validateCompiledContract(PipelineReleaseRecord release) {
        if (serializedCoordination()) {
            if (release.contract().canonicalTypes().isEmpty()) {
                throw new IllegalStateException("Serialized coordination requires a pinned canonical catalog");
            }
            for (var step : release.contract().steps()) {
                if (!step.deferredCompletion().isEmpty()) {
                    Object descriptor = step.deferredCompletion().get("runtimeDescriptor");
                    if (!(descriptor instanceof Map<?, ?> metadata) || !(metadata.get("stepId") instanceof String stepId)) {
                        throw new IllegalStateException("Serialized coordination requires pinned Await metadata");
                    }
                    org.pipelineframework.awaitable.PinnedAwaitDescriptor.resolve(release.contract(), stepId);
                }
            }
            return;
        }
        var compiled = contractLoader.load().orElseThrow(() -> new IllegalStateException("Generated Coordinator Contract is unavailable"));
        if (!compiled.equals(release.contract())) {
            throw new IllegalStateException("Registered REST targeting requires the Coordinator's generated Contract and layout; differing Contracts are unsupported");
        }
    }

    private PipelineReleaseArtifactDescriptor wholeBundle(PipelineReleaseRecord release) {
        Set<String> steps = release.contract().steps().stream().map(PipelineBundleStepDescriptor::authoredName).collect(Collectors.toSet());
        Set<String> capabilities = new HashSet<>(release.contract().capabilities().transitionWorkerProtocols());
        if (release.contract().capabilities().localTransitionExecution()) capabilities.add("local");
        List<PipelineReleaseArtifactDescriptor> candidates = release.descriptor().artifacts().stream()
            .filter(artifact -> ("application-archive".equals(artifact.kind())
                    || serializedCoordination() && "lambda-zip".equals(artifact.kind())) && !steps.isEmpty()
                && artifact.stepIds().containsAll(steps) && artifact.capabilities().containsAll(capabilities)).toList();
        if (candidates.size() != 1) throw new IllegalArgumentException("Registered REST targeting requires one whole-bundle runnable archive; distributed placement is unsupported");
        return candidates.getFirst();
    }

    private boolean eligibleRecord(PipelineWorkerRecord record, PipelineOrchestratorConfig.RegisteredRestTargetConfig target) {
        boolean eligibleState = record.state() == PipelineWorkerState.HEALTHY
            || targetSource().isPresent() && record.state() == PipelineWorkerState.STALE;
        return eligibleState && record.tenantId().equals(target.tenantId())
            && record.pipelineId().equals(target.pipelineId()) && record.contractVersion().equals(target.contractVersion())
            && record.releaseVersion().equals(target.releaseVersion()) && record.workerId().equals(target.workerId())
            && record.protocol().equals(target.protocol()) && record.artifactId().equals(target.artifactId())
            && record.artifactDigest().equals(target.artifactDigest()) && normalizedRecordEndpoint(record.endpoint()).filter(endpoint(target.endpoint())::equals).isPresent();
    }

    private Optional<URI> normalizedRecordEndpoint(String value) {
        try { return Optional.of(endpoint(value)); }
        catch (IllegalArgumentException failure) { return Optional.empty(); }
    }

    private Uni<Selection> probe(
        ValidatedRelease validated,
        List<PipelineOrchestratorConfig.RegisteredRestTargetConfig> targets,
        int index,
        Optional<ExecutionDispatchPin> pin,
        boolean allowVerifiedCache) {
        if (index >= targets.size()) return Uni.createFrom().failure(new IllegalStateException("No verified registered REST worker available"));
        var target = targets.get(index);
        RequiredCapabilities required = validated.required();
        boolean serialized = serializedCoordination();
        String targetWorkerProtocol = workerProtocolOf(target);
        Optional<String> targetConnectorEndpoint = connectorEndpointOf(target);
        Optional<String> targetConnectorSecretRef = connectorSharedSecretRefOf(target);
        boolean polyglotForKey = org.pipelineframework.orchestrator.release.PipelineReleaseDeployment
            .WORKER_PROTOCOL_POLYGLOT_HOST_V1.equals(targetWorkerProtocol);
        VerifiedPinnedTargetKey cacheKey = serialized && target.entryId().isPresent()
            ? new VerifiedPinnedTargetKey(
                target.tenantId(),
                target.pipelineId(),
                target.contractVersion(),
                target.releaseVersion(),
                target.entryId().get(),
                target.workerId(),
                target.artifactId(),
                target.artifactDigest(),
                endpoint(target.endpoint()),
                target.sharedSecretRef(),
                targetWorkerProtocol,
                targetConnectorEndpoint.map(this::endpoint),
                targetConnectorSecretRef,
                required.awaitAuthority(),
                required.commandAuthority())
            : null;

        if (allowVerifiedCache && cacheKey != null) {
            VerifiedPinnedTarget cached = verifiedTargets.get(cacheKey);
            if (cached != null
                && clock.getAsLong() - cached.verifiedAtNanos() < VERIFIED_TARGET_TTL_NANOS
                && (pin.isEmpty() || pin.orElseThrow().deploymentOperationId().equals(cached.binding().deploymentOperationId()))) {
                Uni<Void> verifyWarm = bindingVerifier == null || bindingVerifier.isUnsatisfied()
                    ? Uni.createFrom().voidItem()
                    : bindingVerifier.get().verify(cached.binding());
                return verifyWarm
                    .chain(() -> {
                        Uni<Void> prep = prepareCredential(target.sharedSecretRef());
                        if (polyglotForKey && targetConnectorSecretRef.isPresent()) {
                            prep = prep.chain(() -> prepareCredential(targetConnectorSecretRef.orElseThrow()));
                        }
                        return prep;
                    })
                    .replaceWith(new Selection(target, cached.capability(), Optional.of(cached.binding()), Optional.of(cacheKey)))
                    .onFailure().invoke(failure -> {
                        LOG.warnf("Cached registered REST target re-verification failed for tenant=%s worker=%s (%s)",
                            target.tenantId(), target.workerId(), failure.getClass().getName());
                        verifiedTargets.remove(cacheKey, cached);
                        if (bindingVerifier != null && !bindingVerifier.isUnsatisfied()) {
                            bindingVerifier.get().invalidate(cached.binding());
                        }
                    })
                    .onFailure().recoverWithUni(failure -> probe(validated, targets, index + 1, pin, allowVerifiedCache));
            }
        }

        AtomicReference<PipelineReleaseEntryBinding> resolvedBinding = new AtomicReference<>();
        Uni<Optional<PipelineReleaseEntryBinding>> bindingUni = !serialized
            ? Uni.createFrom().item(Optional.empty())
            : retainedBinding(validated.release(), target).map(binding -> {
                resolvedBinding.set(binding);
                if (pin.isPresent() && !pin.orElseThrow().deploymentOperationId().equals(binding.deploymentOperationId())) {
                    throw new ExecutionPinMismatchException("Execution dispatch revision differs from retained binding");
                }
                return Optional.of(binding);
            });

        return bindingUni.chain(binding -> {
            Uni<Void> prep = prepareCredential(target.sharedSecretRef());
            if (polyglotForKey && targetConnectorSecretRef.isPresent()) {
                prep = prep.chain(() -> prepareCredential(targetConnectorSecretRef.orElseThrow()));
            }
            if (polyglotForKey) {
                PipelineWorkerCapability synthesized = new PipelineWorkerCapability(
                    PipelineWorkerCapability.PROTOCOL_VERSION,
                    "rest",
                    target.pipelineId(),
                    target.contractVersion(),
                    target.releaseVersion(),
                    target.artifactId(),
                    target.artifactDigest(),
                    List.of(TransitionPayloadEncoding.JSON),
                    List.of("rest", "canonical-transition-values-v1",
                        org.pipelineframework.orchestrator.release.PipelineReleaseDeployment.WORKER_PROTOCOL_POLYGLOT_HOST_V1));
                return prep.replaceWith(synthesized);
            }
            return prep.chain(() -> rest.capabilities(endpoint(target.endpoint()), target.sharedSecretRef()));
        }).chain(capability -> {
            if ((serialized && !capability.workerProtocols().contains("canonical-transition-values-v1"))
                || (!polyglotForKey && required.awaitAuthority() && !capability.workerProtocols().contains("await-authority-v1"))
                || (!polyglotForKey && required.commandAuthority() && !capability.workerProtocols().contains(
                    org.pipelineframework.command.CommandStepSupport.COMMAND_AUTHORITY_CAPABILITY))
                || !PipelineWorkerCapability.PROTOCOL_VERSION.equals(capability.protocolVersion())
                || !"rest".equals(capability.providerName()) || !capability.workerProtocols().contains("rest")
                || !capability.payloadEncodings().contains(TransitionPayloadEncoding.JSON)
                || !target.pipelineId().equals(capability.pipelineId()) || !target.contractVersion().equals(capability.contractVersion())
                || !target.releaseVersion().equals(capability.releaseVersion()) || !target.artifactId().equals(capability.artifactId())
                || !target.artifactDigest().equals(capability.artifactDigest())) {
                return Uni.createFrom().<Selection>failure(new IllegalStateException("Registered REST worker capability is unverified"));
            }
            return workers.list(target.tenantId(), target.pipelineId(), System.currentTimeMillis(),
                PipelineReleaseRuntimeBeans.workerStaleAfter(config)).map(records -> {
                    if (records.stream().noneMatch(record -> eligibleRecord(record, target))) throw new IllegalStateException("Registered worker became unavailable");
                    PipelineReleaseEntryBinding resolved = resolvedBinding.get();
                    if (cacheKey != null && resolved != null) {
                        if (verifiedTargets.size() >= MAX_CACHE_ENTRIES) {
                            verifiedTargets.clear();
                        }
                        verifiedTargets.put(cacheKey, new VerifiedPinnedTarget(resolved, capability, clock.getAsLong()));
                    }
                    return new Selection(target, capability, Optional.ofNullable(resolved), Optional.ofNullable(cacheKey));
                });
        }).onFailure().invoke(failure -> {
            LOG.warnf("Registered REST capability probe failed for tenant=%s worker=%s (%s)",
                target.tenantId(), target.workerId(), failure.getClass().getName());
            if (!(failure instanceof ExecutionPinMismatchException)) {
                VerifiedPinnedTarget evicted = cacheKey != null ? verifiedTargets.remove(cacheKey) : null;
                PipelineReleaseEntryBinding toInvalidate = resolvedBinding.get() != null
                    ? resolvedBinding.get()
                    : (evicted != null ? evicted.binding() : null);
                if (toInvalidate != null && bindingVerifier != null && !bindingVerifier.isUnsatisfied()) {
                    bindingVerifier.get().invalidate(toInvalidate);
                }
            }
        })
            .onFailure().recoverWithUni(failure -> probe(validated, targets, index + 1, pin, allowVerifiedCache));
    }

    private static final class ExecutionPinMismatchException extends IllegalStateException {
        private ExecutionPinMismatchException(String message) {
            super(message);
        }
    }

    private record RequiredCapabilities(boolean awaitAuthority, boolean commandAuthority) {}

    private record ValidatedRelease(
        PipelineReleaseRecord release,
        PipelineReleaseArtifactDescriptor runnable,
        RequiredCapabilities required) {}

    private record ReleaseCacheKey(String tenantId, String pipelineId, String releaseVersion) {}

    private record CachedRelease(ValidatedRelease validated, long loadedAtNanos) {}

    private record VerifiedPinnedTargetKey(
        String tenantId,
        String pipelineId,
        String contractVersion,
        String releaseVersion,
        String entryId,
        String workerId,
        String artifactId,
        String artifactDigest,
        URI endpoint,
        String sharedSecretRef,
        String workerProtocol,
        Optional<URI> connectorEndpoint,
        Optional<String> connectorSharedSecretRef,
        boolean requiresAwait,
        boolean requiresCommand) {}

    private record VerifiedPinnedTarget(
        PipelineReleaseEntryBinding binding,
        PipelineWorkerCapability capability,
        long verifiedAtNanos) {}

    private record Selection(
        PipelineOrchestratorConfig.RegisteredRestTargetConfig target,
        PipelineWorkerCapability capability,
        Optional<PipelineReleaseEntryBinding> binding,
        Optional<VerifiedPinnedTargetKey> cacheKey) {}
}
