package org.pipelineframework.orchestrator;

import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import io.smallrye.common.annotation.Blocking;
import io.smallrye.mutiny.Uni;
import org.jboss.logging.Logger;
import org.pipelineframework.awaitable.AwaitTransitionScope;
import org.pipelineframework.config.pipeline.PipelineJson;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/**
 * Signed Coordinator callback endpoint for asynchronous worker handoff
 * ({@code POST /pipeline/coordinator/transitions/callback}).
 *
 * <p>Verifies per-worker HMAC authentication + pinned Release/Worker/Entry identity, enforces
 * payload byte bounds, records the single authoritative Coordinator {@link StepUsageRecord}
 * (measuring {@code workerWallMs} strictly from Coordinator-persisted {@code dispatchedAtEpochMs}),
 * releases the decoupled distributed concurrency reservation, and commits the fenced CAS
 * execution transition while rejecting stale, cancelled, or timed-out callbacks cleanly.
 */
@ApplicationScoped
@Path(RestTransitionWorkerProtocol.COORDINATOR_RESOURCE_ROOT)
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public class RestAsyncTransitionCallbackResource {

    private static final Logger LOG = Logger.getLogger(RestAsyncTransitionCallbackResource.class);
    private static final ObjectMapper JSON = PipelineJson.mapper();

    @Inject
    PipelineOrchestratorConfig orchestratorConfig;

    @Inject
    PipelineOrchestratorBudgetsConfig budgetsConfig;

    @Inject
    PipelineOrchestratorWorkerDispatchConfig workerDispatchConfig;

    @Inject
    ControlPlaneSecretResolver secretResolver;

    @Inject
    RegisteredRestWorkerTargets registeredTargets;

    @Inject
    Instance<ExecutionStateStore> executionStateStores;

    @Inject
    Instance<AsyncTransitionDispatchStore> dispatchStores;

    @Inject
    CoordinatorStepUsageRecorder stepUsageRecorder;

    @Inject
    LocalControlPlaneAdmissionPolicy admissionPolicy;

    private final ExecutionStateStore directExecutionStateStore;
    private final AsyncTransitionDispatchStore directDispatchStore;
    private final TransitionWorkerNonceReplayGuard nonceReplayGuard = new TransitionWorkerNonceReplayGuard();

    public RestAsyncTransitionCallbackResource() {
        this.directExecutionStateStore = null;
        this.directDispatchStore = null;
    }

    RestAsyncTransitionCallbackResource(
        PipelineOrchestratorConfig orchestratorConfig,
        PipelineOrchestratorBudgetsConfig budgetsConfig,
        PipelineOrchestratorWorkerDispatchConfig workerDispatchConfig,
        ControlPlaneSecretResolver secretResolver,
        RegisteredRestWorkerTargets registeredTargets,
        ExecutionStateStore executionStateStore,
        AsyncTransitionDispatchStore dispatchStore,
        CoordinatorStepUsageRecorder stepUsageRecorder,
        LocalControlPlaneAdmissionPolicy admissionPolicy
    ) {
        this.orchestratorConfig = orchestratorConfig;
        this.budgetsConfig = budgetsConfig;
        this.workerDispatchConfig = workerDispatchConfig;
        this.secretResolver = secretResolver;
        this.registeredTargets = registeredTargets;
        this.directExecutionStateStore = executionStateStore;
        this.directDispatchStore = dispatchStore;
        this.stepUsageRecorder = stepUsageRecorder;
        this.admissionPolicy = admissionPolicy;
    }

    @POST
    @Path(RestTransitionWorkerProtocol.ASYNC_CALLBACK_RESOURCE_PATH)
    @Blocking
    public Uni<Response> handleCallback(
        @HeaderParam(TransitionWorkerSignature.TIMESTAMP_HEADER) String timestamp,
        @HeaderParam(TransitionWorkerSignature.NONCE_HEADER) String nonce,
        @HeaderParam(TransitionWorkerSignature.SIGNATURE_HEADER) String signature,
        byte[] body
    ) {
        if (!isEnabled()) {
            return Uni.createFrom().item(Response.status(Response.Status.NOT_FOUND).build());
        }
        byte[] payload = body == null ? new byte[0] : body;
        int regionalCap = regionalPayloadCapBytes();
        if (regionalCap > 0 && payload.length > regionalCap) {
            return Uni.createFrom().item(Response.status(Response.Status.REQUEST_ENTITY_TOO_LARGE)
                .entity(ControlPlaneRejectionCode.TRANSITION_PAYLOAD_TOO_LARGE)
                .build());
        }
        AsyncTransitionCallbackEnvelope callback;
        try {
            callback = JSON.readValue(payload, AsyncTransitionCallbackEnvelope.class);
        } catch (JacksonException | IllegalArgumentException malformed) {
            return Uni.createFrom().item(Response.status(Response.Status.BAD_REQUEST).build());
        }
        if (callback == null) {
            return Uni.createFrom().item(Response.status(Response.Status.BAD_REQUEST).build());
        }
        if (stepUsageRecorder != null) {
            int tenantCap = stepUsageRecorder.effectiveMaxTransitionPayloadBytes(callback.tenantId());
            if (tenantCap > 0 && payload.length > tenantCap) {
                return Uni.createFrom().item(Response.status(Response.Status.REQUEST_ENTITY_TOO_LARGE)
                    .entity(ControlPlaneRejectionCode.TRANSITION_PAYLOAD_TOO_LARGE)
                    .build());
            }
        }
        return authenticateCallback(callback, timestamp, nonce, signature, payload)
            .chain(authenticated -> {
                if (!authenticated) {
                    return Uni.createFrom().item(Response.status(Response.Status.UNAUTHORIZED).build());
                }
                return settleCallback(callback, payload.length);
            });
    }

    /**
     * Settles one expired unsettled async dispatch: marks the execution
     * {@link ExecutionStatus#REMOTE_OUTCOME_UNKNOWN} (ADR-0014), charges the full hard timeout
     * window via {@link StepUsageRecord}, and releases any distributed concurrency lease.
     */
    public Uni<Boolean> settleTimedOutDispatch(AsyncTransitionDispatchRecord dispatch, long nowEpochMs) {
        Objects.requireNonNull(dispatch, "dispatch must not be null");
        long hardTimeoutMs = Math.max(0L, dispatch.deadlineEpochMs() - dispatch.dispatchedAtEpochMs());
        return activeExecutionStateStore().markRemoteOutcomeUnknown(
                dispatch.tenantId(),
                dispatch.executionId(),
                dispatch.executionVersion(),
                dispatch.transitionKey(),
                "ASYNC_WORKER_TIMEOUT",
                "Async worker did not deliver signed callback within " + hardTimeoutMs + "ms",
                nowEpochMs)
            .chain(committed -> {
                if (committed.isEmpty()) {
                    // Another writer (or an earlier timeout/callback attempt whose usage write failed)
                    // already advanced the execution.
                    return activeExecutionStateStore().getExecution(dispatch.tenantId(), dispatch.executionId())
                        .chain(current -> {
                            if (current.isPresent()
                                && dispatch.transitionKey().equals(current.get().lastTransitionKey())) {
                                ExecutionStatus status = current.get().status();
                                if (status == ExecutionStatus.REMOTE_OUTCOME_UNKNOWN) {
                                    // Earlier timeout sweep advanced the execution but failed before settlement;
                                    // retry the deterministic timeout charge before marking settled.
                                    return recordUsageOrFail(
                                            dispatch,
                                            hardTimeoutMs,
                                            0L,
                                            StepUsageStatus.TIMED_OUT,
                                            0L,
                                            "async-timeout",
                                            nowEpochMs)
                                        .chain(() -> activeDispatchStore().markSettled(
                                            dispatch.tenantId(), dispatch.executionId(), dispatch.transitionKey(), nowEpochMs))
                                        .invoke(ignored -> releaseReservation(dispatch));
                                }
                                if (status == ExecutionStatus.SUCCEEDED
                                    || status == ExecutionStatus.WAITING_EXTERNAL
                                    || status == ExecutionStatus.FAILED) {
                                    // Winning callback advanced the execution and died before settlement, and the
                                    // dispatch deadline has now passed so retries can no longer settle it.
                                    StepUsageStatus recoveredStatus = status == ExecutionStatus.FAILED
                                        ? StepUsageStatus.FAILED
                                        : (status == ExecutionStatus.WAITING_EXTERNAL
                                            ? StepUsageStatus.WAITING_EXTERNAL
                                            : StepUsageStatus.COMPLETED);
                                    return recordUsageOrFail(
                                            dispatch,
                                            hardTimeoutMs,
                                            0L,
                                            recoveredStatus,
                                            0L,
                                            "async-callback",
                                            nowEpochMs)
                                        .chain(() -> activeDispatchStore().markSettled(
                                            dispatch.tenantId(), dispatch.executionId(), dispatch.transitionKey(), nowEpochMs))
                                        .invoke(ignored -> releaseReservation(dispatch));
                                }
                            }
                            boolean callbackMayBeSettling = current.isPresent()
                                && (current.get().status() == ExecutionStatus.SUCCEEDED
                                    || current.get().status() == ExecutionStatus.WAITING_EXTERNAL
                                    || current.get().status() == ExecutionStatus.RUNNING);
                            if (callbackMayBeSettling) {
                                return Uni.createFrom().item(false);
                            }
                            return activeDispatchStore().markSettled(
                                    dispatch.tenantId(), dispatch.executionId(), dispatch.transitionKey(), nowEpochMs)
                                .invoke(ignored -> releaseReservation(dispatch))
                                .replaceWith(false);
                        });
                }
                return recordUsageOrFail(
                        dispatch,
                        hardTimeoutMs,
                        0L,
                        StepUsageStatus.TIMED_OUT,
                        0L,
                        "async-timeout",
                        nowEpochMs)
                    .chain(() -> activeDispatchStore().markSettled(
                        dispatch.tenantId(), dispatch.executionId(), dispatch.transitionKey(), nowEpochMs))
                    .invoke(ignored -> releaseReservation(dispatch));
            });
    }

    /** Sweeps expired unsettled async dispatches up to {@code limit}. */
    public Uni<Integer> sweepExpiredDispatches(long nowEpochMs, int limit) {
        return activeDispatchStore().findExpiredUnsettled(nowEpochMs, limit)
            .chain(expired -> {
                Uni<Integer> chain = Uni.createFrom().item(0);
                for (AsyncTransitionDispatchRecord dispatch : expired) {
                    chain = chain.chain(count -> settleTimedOutDispatch(dispatch, nowEpochMs)
                        .map(settled -> settled ? count + 1 : count));
                }
                return chain;
            });
    }

    private Uni<Response> settleCallback(AsyncTransitionCallbackEnvelope callback, long callbackBytes) {
        long now = System.currentTimeMillis();
        return activeDispatchStore().findDispatch(callback.tenantId(), callback.executionId(), callback.transitionKey())
            .chain(found -> {
                if (found.isEmpty()) {
                    return Uni.createFrom().item(Response.status(Response.Status.CONFLICT)
                        .entity("UNKNOWN_ASYNC_DISPATCH").build());
                }
                AsyncTransitionDispatchRecord dispatch = found.get();
                if (!dispatch.dispatchId().equals(callback.dispatchId())
                    || !dispatch.workerId().equals(callback.workerId())
                    || !dispatch.entryId().equals(callback.entryId())
                    || !dispatch.pipelineId().equals(callback.pipelineId())
                    || !dispatch.contractVersion().equals(callback.contractVersion())
                    || !dispatch.releaseVersion().equals(callback.releaseVersion())) {
                    return Uni.createFrom().item(Response.status(Response.Status.UNAUTHORIZED)
                        .entity("DISPATCH_IDENTITY_MISMATCH").build());
                }
                if (dispatch.executionVersion() != callback.executionVersion()) {
                    return Uni.createFrom().item(Response.status(Response.Status.CONFLICT)
                        .entity("STALE_EXECUTION_VERSION").build());
                }
                if (dispatch.settled()) {
                    return Uni.createFrom().item(Response.status(Response.Status.CONFLICT)
                        .entity("STALE_DISPATCH_CALLBACK").build());
                }
                if (now >= dispatch.deadlineEpochMs()) {
                    return Uni.createFrom().item(Response.status(Response.Status.CONFLICT)
                        .entity("DISPATCH_DEADLINE_EXCEEDED").build());
                }
                long wallMs = dispatch.boundedWorkerWallMs(now);
                return commitFencedOutcome(dispatch, callback, wallMs, callbackBytes, now);
            });
    }

    private Uni<Response> commitFencedOutcome(
        AsyncTransitionDispatchRecord dispatch,
        AsyncTransitionCallbackEnvelope callback,
        long wallMs,
        long callbackBytes,
        long now
    ) {
        TransitionWireResult wire = callback.result();
        Uni<Optional<ExecutionRecord<Object, Object>>> stateCommit;
        long[] finishedItemsHolder = new long[] {0L};
        if (wire.outcome() == TransitionWorkerOutcome.COMPLETED) {
            if (wire.pageCompletion() != null && wire.pageCompletion().filter(page -> !page.exhausted()).isPresent()) {
                return Uni.createFrom().item(Response.status(Response.Status.NOT_IMPLEMENTED)
                    .entity("PAGED_ASYNC_CALLBACK_NOT_SUPPORTED").build());
            }
            if (wire.terminalInputPassthrough()) {
                stateCommit = activeExecutionStateStore().getExecution(dispatch.tenantId(), dispatch.executionId())
                    .chain(existing -> {
                        if (existing.isEmpty()) {
                            return Uni.createFrom().item(Optional.<ExecutionRecord<Object, Object>>empty());
                        }
                        Object retained = unwrapRetainedInput(existing.get().inputPayload());
                        if (retained instanceof List<?> list) {
                            finishedItemsHolder[0] = list.size();
                        } else if (retained != null) {
                            finishedItemsHolder[0] = 1L;
                        }
                        return activeExecutionStateStore().markSucceeded(
                            dispatch.tenantId(),
                            dispatch.executionId(),
                            dispatch.executionVersion(),
                            dispatch.transitionKey(),
                            retained,
                            now);
                    });
            } else {
                List<SerializedTransitionPayload> outputs = wire.outputPayloads() == null ? List.of() : wire.outputPayloads();
                Object persistedResult = outputs.size() == 1 ? outputs.get(0) : outputs;
                finishedItemsHolder[0] = outputs.size();
                stateCommit = activeExecutionStateStore().markSucceeded(
                    dispatch.tenantId(),
                    dispatch.executionId(),
                    dispatch.executionVersion(),
                    dispatch.transitionKey(),
                    persistedResult,
                    now);
            }
        } else if (wire.outcome() == TransitionWorkerOutcome.WAITING_EXTERNAL) {
            TransitionAwaitSuspension suspension = wire.awaitSuspension();
            if (suspension == null || suspension.unitId() == null || suspension.unitId().isBlank()) {
                return Uni.createFrom().item(Response.status(Response.Status.BAD_REQUEST)
                    .entity("MISSING_AWAIT_SUSPENSION").build());
            }
            stateCommit = activeExecutionStateStore().markWaitingExternal(
                dispatch.tenantId(),
                dispatch.executionId(),
                dispatch.executionVersion(),
                dispatch.transitionKey(),
                suspension.unitId(),
                suspension.stepIndex(),
                now);
        } else {
            String errorCode = wire.failure() != null && wire.failure().failureClass() != null
                ? wire.failure().failureClass()
                : "ASYNC_WORKER_FAILED";
            String errorMessage = wire.failure() != null && wire.failure().message() != null
                ? wire.failure().message()
                : "Async worker transition failed";
            if (RemoteTransitionOutcomeUnknownException.class.getName().equals(errorCode)) {
                stateCommit = activeExecutionStateStore().markRemoteOutcomeUnknown(
                    dispatch.tenantId(),
                    dispatch.executionId(),
                    dispatch.executionVersion(),
                    dispatch.transitionKey(),
                    errorCode,
                    errorMessage,
                    now);
            } else {
                stateCommit = activeExecutionStateStore().markTerminalFailure(
                    dispatch.tenantId(),
                    dispatch.executionId(),
                    dispatch.executionVersion(),
                    ExecutionStatus.FAILED,
                    dispatch.transitionKey(),
                    errorCode,
                    errorMessage,
                    now);
            }
        }
        return stateCommit.chain(committed -> {
            if (committed.isPresent()) {
                long recordedFinishedItems = finishedItemsHolder[0];
                return recordUsageOrFail(
                        dispatch,
                        wallMs,
                        callbackBytes,
                        usageStatus(wire),
                        recordedFinishedItems,
                        "async-callback",
                        now)
                    .chain(() -> activeDispatchStore().markSettled(
                        dispatch.tenantId(), dispatch.executionId(), dispatch.transitionKey(), now))
                    .map(firstSettlement -> {
                        releaseReservation(dispatch);
                        if (!firstSettlement) {
                            return Response.status(Response.Status.CONFLICT)
                                .entity("STALE_DISPATCH_CALLBACK").build();
                        }
                        return Response.ok("{\"settled\":true}").build();
                    });
            }
            // CAS lost: check whether this dispatch itself won on an earlier attempt that failed before
            // settlement. Only retry usage+settlement (under the same deterministic "async-callback" phase)
            // when the execution's lastTransitionKey matches this dispatch; never double-charge a losing race.
            return activeExecutionStateStore().getExecution(dispatch.tenantId(), dispatch.executionId())
                .chain(existing -> {
                    boolean wonEarlier = existing.isPresent()
                        && dispatch.transitionKey().equals(existing.get().lastTransitionKey());
                    if (!wonEarlier) {
                        return Uni.createFrom().item(Response.status(Response.Status.CONFLICT)
                            .entity("STALE_EXECUTION_VERSION").build());
                    }
                    return recordUsageOrFail(
                            dispatch,
                            wallMs,
                            callbackBytes,
                            usageStatus(wire),
                            finishedItemsHolder[0],
                            "async-callback",
                            now)
                        .chain(() -> activeDispatchStore().markSettled(
                            dispatch.tenantId(), dispatch.executionId(), dispatch.transitionKey(), now))
                        .map(firstSettlement -> {
                            releaseReservation(dispatch);
                            return Response.status(Response.Status.CONFLICT)
                                .entity(firstSettlement ? "STALE_EXECUTION_VERSION" : "STALE_DISPATCH_CALLBACK")
                                .build();
                        });
                });
        });
    }

    private static Object unwrapRetainedInput(Object inputPayload) {
        if (inputPayload instanceof ExecutionInputSnapshot snapshot) {
            return snapshot.payload();
        }
        return inputPayload;
    }

    private Uni<Boolean> authenticateCallback(
        AsyncTransitionCallbackEnvelope callback,
        String timestamp,
        String nonce,
        String signature,
        byte[] body
    ) {
        if (timestamp == null || timestamp.isBlank()
            || nonce == null || nonce.isBlank()
            || signature == null || signature.isBlank()) {
            return Uni.createFrom().item(false);
        }
        long received;
        try {
            received = TransitionWorkerSignature.parseTimestamp(timestamp);
        } catch (RuntimeException invalid) {
            return Uni.createFrom().item(false);
        }
        long tolerance = orchestratorConfig == null || orchestratorConfig.workerRest() == null
            ? 120_000L
            : Math.max(0L, orchestratorConfig.workerRest().signatureTolerance().toMillis());
        long now = System.currentTimeMillis();
        if (received < now - tolerance || received > now + tolerance) {
            return Uni.createFrom().item(false);
        }
        String scopedNonce = callback.tenantId().length() + ":" + callback.tenantId()
            + callback.workerId().length() + ":" + callback.workerId()
            + callback.entryId().length() + ":" + callback.entryId() + nonce;
        if (registeredTargets != null && RegisteredRestWorkerTargets.enabled(orchestratorConfig)) {
            AwaitTransitionScope scope = new AwaitTransitionScope(
                callback.tenantId(),
                callback.executionId(),
                callback.pipelineId(),
                callback.contractVersion(),
                callback.releaseVersion(),
                callback.executionVersion(),
                callback.transitionKey());
            return registeredTargets.lifecycleReportCredentialRef(scope, callback.workerId(), callback.entryId())
                .map(reference -> {
                    String secret = WorkerSecretSupport.resolve(
                        Optional.empty(), Optional.of(reference), secretResolver,
                        "unused", "retained worker credential reference");
                    return verifySignature(secret, timestamp, nonce, signature, body)
                        && nonceReplayGuard.accept(scopedNonce, received, now, tolerance);
                })
                .onFailure().recoverWithItem(false);
        }
        String sharedSecret = resolveLegacySharedSecret();
        if (sharedSecret == null || sharedSecret.isBlank()) {
            return Uni.createFrom().item(false);
        }
        boolean valid = verifySignature(sharedSecret, timestamp, nonce, signature, body)
            && nonceReplayGuard.accept(scopedNonce, received, now, tolerance);
        return Uni.createFrom().item(valid);
    }

    private static boolean verifySignature(
        String secret,
        String timestamp,
        String nonce,
        String signature,
        byte[] body
    ) {
        String expected = TransitionWorkerSignature.sign(
            secret,
            RestTransitionWorkerProtocol.ASYNC_CALLBACK_METHOD,
            RestTransitionWorkerProtocol.ASYNC_CALLBACK_PATH,
            timestamp,
            nonce,
            body);
        return TransitionWorkerSignature.matches(expected, signature);
    }

    private Uni<Void> recordUsageOrFail(
        AsyncTransitionDispatchRecord dispatch,
        long wallMs,
        long responseBytes,
        StepUsageStatus status,
        long finishedItems,
        String phase,
        long now
    ) {
        if (stepUsageRecorder == null) {
            return Uni.createFrom().voidItem();
        }
        var input = new CoordinatorStepUsageRecorder.StepObservationInput(
            dispatch.tenantId(),
            dispatch.pipelineId(),
            dispatch.contractVersion(),
            dispatch.releaseVersion(),
            dispatch.executionId(),
            dispatch.stepIndex(),
            Optional.empty(),
            dispatch.attempt(),
            dispatch.transitionKey(),
            phase,
            1,
            wallMs,
            dispatch.declaredWorkerMemoryMb(),
            dispatch.requestPayloadBytes(),
            responseBytes,
            status,
            finishedItems,
            now);
        return stepUsageRecorder.recordStep(input)
            .replaceWithVoid()
            .onFailure().invoke(failure ->
                LOG.warnf(failure, "Failed to record async step usage before settlement dispatchId=%s", dispatch.dispatchId()));
    }

    private void releaseReservation(AsyncTransitionDispatchRecord dispatch) {
        if (admissionPolicy != null && dispatch.distributedReservation().isPresent()) {
            admissionPolicy.releaseDecoupledDistributedReservation(dispatch.distributedReservation().get());
        }
    }

    private static StepUsageStatus usageStatus(TransitionWireResult wire) {
        if (wire == null || wire.outcome() == TransitionWorkerOutcome.FAILED) {
            return StepUsageStatus.FAILED;
        }
        return wire.outcome() == TransitionWorkerOutcome.WAITING_EXTERNAL
            ? StepUsageStatus.WAITING_EXTERNAL
            : StepUsageStatus.COMPLETED;
    }

    private boolean isEnabled() {
        return (orchestratorConfig != null
                && orchestratorConfig.controlPlane() != null
                && orchestratorConfig.controlPlane().enabled())
            || (workerDispatchConfig != null
                && "ASYNC_LAMBDA_CALLBACK".equalsIgnoreCase(workerDispatchConfig.dispatchMode()));
    }

    private int regionalPayloadCapBytes() {
        if (budgetsConfig == null) {
            return 0;
        }
        return Math.max(0, budgetsConfig.maxTransitionPayloadBytes());
    }

    private ExecutionStateStore activeExecutionStateStore() {
        if (directExecutionStateStore != null) {
            return directExecutionStateStore;
        }
        String provider = orchestratorConfig == null || orchestratorConfig.stateProvider() == null
            ? "memory"
            : orchestratorConfig.stateProvider().trim().toLowerCase(Locale.ROOT);
        if (executionStateStores != null) {
            Optional<ExecutionStateStore> matched = executionStateStores.stream()
                .filter(store -> provider.equals(store.providerName().toLowerCase(Locale.ROOT)))
                .max(Comparator.comparingInt(ExecutionStateStore::priority));
            if (matched.isPresent()) {
                return matched.get();
            }
            Optional<ExecutionStateStore> highest = executionStateStores.stream()
                .max(Comparator.comparingInt(ExecutionStateStore::priority));
            if (highest.isPresent()) {
                return highest.get();
            }
        }
        throw new IllegalStateException("No ExecutionStateStore available for provider '" + provider + "'");
    }

    private AsyncTransitionDispatchStore activeDispatchStore() {
        if (directDispatchStore != null) {
            return directDispatchStore;
        }
        String provider = orchestratorConfig == null || orchestratorConfig.stateProvider() == null
            ? "memory"
            : orchestratorConfig.stateProvider().trim().toLowerCase(Locale.ROOT);
        if (dispatchStores != null) {
            Optional<AsyncTransitionDispatchStore> matched = dispatchStores.stream()
                .filter(store -> provider.equals(store.providerName().toLowerCase(Locale.ROOT)))
                .max(Comparator.comparingInt(AsyncTransitionDispatchStore::priority));
            if (matched.isPresent()) {
                return matched.get();
            }
            if ("memory".equals(provider) || "in-memory".equals(provider)) {
                Optional<AsyncTransitionDispatchStore> highest = dispatchStores.stream()
                    .max(Comparator.comparingInt(AsyncTransitionDispatchStore::priority));
                if (highest.isPresent()) {
                    return highest.get();
                }
            }
            throw new IllegalStateException(
                "No AsyncTransitionDispatchStore available for configured state provider '" + provider + "'");
        }
        throw new IllegalStateException("No AsyncTransitionDispatchStore available");
    }

    private String resolveLegacySharedSecret() {
        if (orchestratorConfig == null || orchestratorConfig.workerRest() == null) {
            return "";
        }
        try {
            return WorkerSecretSupport.resolve(
                orchestratorConfig.workerRest().sharedSecret(),
                orchestratorConfig.workerRest().sharedSecretRef(),
                secretResolver,
                "pipeline.orchestrator.worker.rest.shared-secret",
                "pipeline.orchestrator.worker.rest.shared-secret-ref");
        } catch (RuntimeException unavailable) {
            return "";
        }
    }
}
