package org.pipelineframework;

import org.pipelineframework.orchestrator.AwaitSemanticSelection;

import org.pipelineframework.awaitable.AwaitInteractionCursor;

import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.function.IntSupplier;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import io.smallrye.mutiny.Uni;
import org.jboss.logging.Logger;
import org.pipelineframework.checkpoint.CheckpointPublicationService;
import org.pipelineframework.config.pipeline.PipelineOrderResourceLoader;
import org.pipelineframework.awaitable.AwaitCompletionCommand;
import org.pipelineframework.awaitable.AwaitCompletionResult;
import org.pipelineframework.awaitable.AwaitCoordinator;
import org.pipelineframework.awaitable.AwaitInteractionRecord;
import org.pipelineframework.awaitable.AwaitLiveCompletionRegistry;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionDecision;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionException;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionOperation;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionRequest;
import org.pipelineframework.orchestrator.CoordinatorSweepResult;
import org.pipelineframework.orchestrator.AwaitItemContinuationCommand;
import org.pipelineframework.orchestrator.AwaitItemContinuationResult;
import org.pipelineframework.orchestrator.AwaitSemanticCheckpoint;
import org.pipelineframework.telemetry.AwaitReplayLifecycleEvent;
import org.pipelineframework.telemetry.PipelineReplayTelemetry;
import org.pipelineframework.orchestrator.DeadLetterPublisher;
import org.pipelineframework.orchestrator.ExecutionInputSnapshot;
import org.pipelineframework.orchestrator.SerializedTransitionPayload;
import org.pipelineframework.orchestrator.ExecutionRedriveResult;
import org.pipelineframework.orchestrator.ExecutionRedriveIntent;
import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionResultShapeResolver;
import org.pipelineframework.orchestrator.ExecutionSemanticCheckpoint;
import org.pipelineframework.orchestrator.ExecutionStateStore;
import org.pipelineframework.orchestrator.ExecutionWorkItem;
import org.pipelineframework.orchestrator.OrchestratorIdempotencyPolicy;
import org.pipelineframework.orchestrator.OrchestratorMode;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.PipelineReleaseIdentityResolver;
import org.pipelineframework.orchestrator.PipelineRuntimeIdentityObservation;
import org.pipelineframework.orchestrator.PipelineTransitionWorker;
import org.pipelineframework.orchestrator.TransitionPayloadCodec;
import org.pipelineframework.orchestrator.JsonTransitionPayloadCodec;
import org.pipelineframework.orchestrator.TransitionWorkerExecutor;
import org.pipelineframework.orchestrator.WorkDispatcher;
import org.pipelineframework.orchestrator.controlplane.SegmentBoundaryLedger;
import org.pipelineframework.orchestrator.release.LocalPipelineReleaseActivation;
import org.pipelineframework.orchestrator.release.PipelineReleaseRegistry;
import org.pipelineframework.orchestrator.dto.ExecutionStatusDto;
import org.pipelineframework.orchestrator.dto.RunAsyncAcceptedDto;
import org.pipelineframework.objectpublish.ObjectPublishCompletionService;
import org.pipelineframework.command.CommandEffectStore;
import org.pipelineframework.command.InMemoryCommandEffectStore;
import org.pipelineframework.orchestrator.DurableStoreMetadata;
import org.pipelineframework.query.QueryCaptureStore;

/**
 * Coordinates queue-mode orchestration lifecycle and provider interactions.
 */
@ApplicationScoped
class QueueAsyncCoordinator {

  private static final Logger LOG = Logger.getLogger(QueueAsyncCoordinator.class);
  private static final AwaitItemContinuationHandler NOOP_ITEM_CONTINUATION_HANDLER =
      AwaitContinuations.NOOP_ITEM_CONTINUATION_HANDLER;

  @Inject
  PipelineOrchestratorConfig orchestratorConfig;

  @Inject
  Instance<CommandEffectStore> commandEffectStores;

  @Inject
  Instance<QueryCaptureStore> queryCaptureStores;

  @Inject
  Instance<ExecutionStateStore> executionStateStores;

  @Inject
  Instance<WorkDispatcher> workDispatchers;

  @Inject
  Instance<DeadLetterPublisher> deadLetterPublishers;

  @Inject
  ExecutionInputPolicy executionInputPolicy;

  @Inject
  ExecutionFailureHandler executionFailureHandler;

  @Inject
  ExecutionResultShapeResolver executionResultShapeResolver;

  @Inject
  CheckpointPublicationService checkpointPublicationService;

  @Inject
  ObjectPublishCompletionService objectPublishCompletionService;

  @Inject
  AwaitCoordinator awaitCoordinator;

  @Inject
  AwaitLiveCompletionRegistry awaitLiveCompletionRegistry;

  @Inject
  TransitionWorkerExecutor transitionWorkerExecutor;

  @Inject
  TransitionPayloadCodec transitionPayloadCodec;

  @Inject
  org.pipelineframework.orchestrator.RegisteredRestWorkerTargets registeredTargets;

  @Inject
  org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder stepUsageRecorder;

  @Inject
  PipelineReleaseIdentityResolver releaseIdentityResolver;

  @Inject
  LocalPipelineReleaseActivation localReleaseActivation;

  @Inject
  PipelineReleaseRegistry releaseRegistry;

  @Inject
  ControlPlaneAdmissionPolicy controlPlaneAdmissionPolicy;

  @Inject SegmentBoundaryLedger segmentBoundaryLedger;
  @Inject Instance<QueueAsyncMaintenanceHoldFlow> maintenanceHoldFlows;
  volatile QueueAsyncMaintenanceHoldFlow maintenanceHoldFlow;

  private volatile TransitionPayloadCodec fallbackTransitionPayloadCodec;
  private volatile PipelineReleaseIdentityResolver fallbackReleaseIdentityResolver;
  private volatile ControlPlaneAdmissionPolicy fallbackAdmissionPolicy;
  private volatile AwaitContinuations awaitContinuations;
  private volatile ExecutionReadModel executionReadModel;
  private volatile QueueAsyncSubmissionFlow submissionFlow;
  private volatile QueueAsyncRedriveFlow redriveFlow;
  private volatile QueueAsyncSweepFlow sweepFlow;
  private final CachedIntSupplier pipelineStepCount = new CachedIntSupplier(this::loadPipelineStepCount);

  @Inject
  PipelineReplayTelemetry telemetry;

  volatile ExecutionStateStore executionStateStore;

  org.pipelineframework.orchestrator.NativeExecutionAdmissionStore nativeAdmissionStore() {
    if (!ensureQueueModeReady()) {
      throw queueModeDisabledException();
    }
    if (!(executionStateStore instanceof org.pipelineframework.orchestrator.NativeExecutionAdmissionStore nativeStore)) {
      throw new UnsupportedOperationException("Strict native execution admission is unsupported by this state provider");
    }
    return nativeStore;
  }

  Uni<org.pipelineframework.orchestrator.ExecutionAdmissionResult> admitExecution(
      Object input, org.pipelineframework.orchestrator.ExecutionAdmissionIntent intent,
      org.pipelineframework.orchestrator.release.PipelineReleaseEvidence evidence) {
    var store = nativeAdmissionStore();
    return store.inspectExistingAdmission(intent).flatMap(existing -> existing.isPresent()
        ? Uni.createFrom().item(existing.get()) : submissionFlow().admit(input, intent, evidence, store));
  }
  volatile WorkDispatcher workDispatcher;
  volatile DeadLetterPublisher deadLetterPublisher;
  private final String queueWorkerId = "worker-" + UUID.randomUUID();

  private volatile boolean queueProvidersInitialized;

  synchronized void initializeQueueMode() {
    if (orchestratorConfig.mode() != OrchestratorMode.QUEUE_ASYNC) {
      return;
    }
    initializeQueueProviders();
  }

  Uni<RunAsyncAcceptedDto> executePipelineAsync(
      Object input,
      String tenantId,
      String idempotencyKey,
      boolean outputStreaming) {
    if (!ensureQueueModeReady()) {
      return Uni.createFrom().failure(queueModeDisabledException());
    }
    return submissionFlow().submit(input, tenantId, idempotencyKey, outputStreaming);
  }

  Uni<RunAsyncAcceptedDto> executePipelineAsync(
      Object input,
      String tenantId,
      String idempotencyKey,
      boolean outputStreaming,
      String pipelineId,
      String contractVersion,
      String releaseVersion) {
    if (!ensureQueueModeReady()) {
      return Uni.createFrom().failure(queueModeDisabledException());
    }
    return submissionFlow().submit(
        input,
        tenantId,
        idempotencyKey,
        outputStreaming,
        pipelineId,
        contractVersion,
        releaseVersion);
  }

  Uni<org.pipelineframework.orchestrator.ExecutionSemanticCheckpoint> getExecutionSemanticCheckpoint(
      String tenantId, String executionId) {
    if (!ensureQueueModeReady()) return Uni.createFrom().failure(queueModeDisabledException());
    return executionReadModel().getExecutionSemanticCheckpoint(tenantId, executionId);
  }

  Uni<Optional<org.pipelineframework.orchestrator.ExecutionSemanticCheckpoint>> getExecutionSemanticCheckpointByClientKey(
      String tenantId, String clientKey) {
    if (!ensureQueueModeReady()) return Uni.createFrom().failure(queueModeDisabledException());
    return executionReadModel().getExecutionSemanticCheckpointByClientKey(tenantId, clientKey);
  }

  Uni<Optional<org.pipelineframework.orchestrator.ExecutionSemanticCheckpoint>> getExecutionSemanticCheckpointByClientKey(
      String tenantId, String clientKey, String pipelineId, String releaseVersion) {
    if (!ensureQueueModeReady()) return Uni.createFrom().failure(queueModeDisabledException());
    return executionReadModel().getExecutionSemanticCheckpointByClientKey(tenantId, clientKey, pipelineId, releaseVersion);
  }

  Uni<Optional<org.pipelineframework.orchestrator.ExecutionClientAdmission>> getExecutionAdmissionByClientKey(
      String tenantId, String clientKey, String pipelineId, String releaseVersion) {
    if (!ensureQueueModeReady()) return Uni.createFrom().failure(queueModeDisabledException());
    return executionReadModel().getExecutionAdmissionByClientKey(tenantId, clientKey, pipelineId, releaseVersion);
  }

  Uni<ExecutionStatusDto> getExecutionStatus(String tenantId, String executionId) {
    if (!ensureQueueModeReady()) {
      return Uni.createFrom().failure(queueModeDisabledException());
    }
    return executionReadModel().getExecutionStatus(tenantId, executionId);
  }

  /** Uses the same queue-mode and admission gates as the existing result read. */
  Uni<SerializedTransitionPayload> getExecutionTypedResult(ExecutionSemanticCheckpoint pin) {
    return Uni.createFrom().deferred(() -> {
      if (!ensureQueueModeReady()) {
        return Uni.createFrom().failure(queueModeDisabledException());
      }
      return executionReadModel().getExecutionTypedResult(pin);
    });
  }

  <T> Uni<T> getExecutionResult(String tenantId, String executionId, Class<?> outputType, boolean outputStreaming) {
    if (!ensureQueueModeReady()) {
      return Uni.createFrom().failure(queueModeDisabledException());
    }
    return executionReadModel().getExecutionResult(tenantId, executionId, outputType, outputStreaming);
  }

  Uni<ExecutionRedriveResult> redriveExecution(
      String tenantId,
      String executionId,
      Long expectedVersion,
      boolean allowFailed,
      String reason) {
    if (!ensureQueueModeReady()) {
      return Uni.createFrom().failure(queueModeDisabledException());
    }
    return redriveFlow().redrive(tenantId, executionId, expectedVersion, allowFailed, reason);
  }

  Uni<ExecutionRedriveResult> redriveExecution(
      String tenantId,
      String executionId,
      Long expectedVersion,
      boolean allowFailed,
      ExecutionRedriveIntent intent,
      String reason) {
    if (!ensureQueueModeReady()) {
      return Uni.createFrom().failure(queueModeDisabledException());
    }
    return redriveFlow().redrive(tenantId, executionId, expectedVersion, allowFailed, intent, reason);
  }

  Uni<ExecutionRedriveResult> redriveExecution(
      String tenantId,
      String executionId,
      Long expectedVersion,
      boolean allowFailed,
      ExecutionRedriveIntent intent,
      String targetCommandId,
      String reason) {
    if (!ensureQueueModeReady()) {
      return Uni.createFrom().failure(queueModeDisabledException());
    }
    return redriveFlow().redrive(
        tenantId, executionId, expectedVersion, allowFailed, intent, targetCommandId, reason);
  }

  Uni<org.pipelineframework.orchestrator.ExecutionCancelResult> cancelExecution(String tenantId, String executionId, Long expectedVersion, String reason) {
    if (!ensureQueueModeReady()) return Uni.createFrom().failure(queueModeDisabledException());
    return new QueueAsyncCancelFlow(orchestratorConfig, executionInputPolicy, executionStateStore, awaitCoordinator,
        admissionPolicy(), this::pipelineId, this::releaseVersion).cancel(tenantId, executionId, expectedVersion, reason);
  }

  Uni<Object> getExecutionResultPayload(String tenantId, String executionId) {
    if (!ensureQueueModeReady()) {
      return Uni.createFrom().failure(queueModeDisabledException());
    }
    return executionReadModel().getExecutionResultPayload(tenantId, executionId);
  }

  Uni<Void> processExecutionWorkItem(ExecutionWorkItem workItem, PipelineTransitionWorker worker) {
    return processExecutionWorkItem(workItem, worker, NOOP_ITEM_CONTINUATION_HANDLER);
  }

  Uni<Void> processExecutionWorkItem(
      ExecutionWorkItem workItem,
      PipelineTransitionWorker worker,
      AwaitItemContinuationHandler itemContinuationHandler) {
    return Uni.createFrom().deferred(() -> {
      if (orchestratorConfig.mode() != OrchestratorMode.QUEUE_ASYNC || workItem == null) {
        return Uni.createFrom().voidItem();
      }
      ensureQueueModeReady();
      if (worker == null) {
        return Uni.createFrom().failure(new IllegalArgumentException("PipelineTransitionWorker must not be null"));
      }
      if (org.pipelineframework.orchestrator.RegisteredRestWorkerTargets.enabled(orchestratorConfig)) {
        return executionStateStore.getExecution(workItem.tenantId(), workItem.executionId())
            .chain(execution -> execution
                .map(registeredTargets::validateExecutionPin)
                .orElseGet(() -> Uni.createFrom().voidItem()))
            .chain(() -> segmentPipeline().process(workItem, worker, itemContinuationHandler));
      }
      return segmentPipeline().process(workItem, worker, itemContinuationHandler);
    });
  }

  Uni<CoordinatorSweepResult> sweepOnce(long nowEpochMs) {
    return sweepOnce(nowEpochMs, NOOP_ITEM_CONTINUATION_HANDLER);
  }

  Uni<CoordinatorSweepResult> sweepOnce(long nowEpochMs,
      org.pipelineframework.orchestrator.AwaitItemContinuationDispatcher dispatcher) {
    Objects.requireNonNull(dispatcher, "dispatcher");
    return Uni.createFrom().deferred(() -> {
      if (!ensureQueueModeReady()) return Uni.createFrom().failure(queueModeDisabledException());
      return sweepFlow().sweepOnce(nowEpochMs).chain(result -> awaitContinuations()
          .sweepDueItemContinuations(nowEpochMs, orchestratorConfig.sweepLimit(), dispatcher).replaceWith(result));
    });
  }

  Uni<CoordinatorSweepResult> sweepOnce(
      long nowEpochMs,
      AwaitItemContinuationHandler itemContinuationHandler) {
    return Uni.createFrom().deferred(() -> {
      if (!ensureQueueModeReady()) {
        return Uni.createFrom().failure(queueModeDisabledException());
      }
      int limit = orchestratorConfig.sweepLimit();
      Uni<CoordinatorSweepResult> sweep = sweepFlow().sweepOnce(nowEpochMs);
      if (itemContinuationHandler == NOOP_ITEM_CONTINUATION_HANDLER) {
        return sweep;
      }
      return sweep
          .onItem().transformToUni(result -> awaitContinuations().sweepDueItemContinuations(
                  nowEpochMs,
                  limit,
                  itemContinuationHandler,
                  saturatedDelay().toMillis())
              .replaceWith(result));
    });
  }

  Uni<AwaitCompletionResult> completeAwait(AwaitCompletionCommand command) {
    return completeAwait(command, NOOP_ITEM_CONTINUATION_HANDLER);
  }

  Uni<Optional<org.pipelineframework.orchestrator.AwaitInteractionView>> getAwaitInteractionView(
      org.pipelineframework.orchestrator.ExecutionSemanticCheckpoint pin, String interactionId) {
    return Uni.createFrom().deferred(() -> executionReadModel().getAwaitInteractionView(pin, interactionId));
  }

  Uni<AwaitCompletionResult> completeHumanAwait(org.pipelineframework.orchestrator.ExecutionSemanticCheckpoint pin,
      AwaitCompletionCommand command, AwaitItemContinuationHandler itemContinuationHandler) {
    return Uni.createFrom().deferred(() -> {
      if (!ensureQueueModeReady()) return Uni.createFrom().failure(queueModeDisabledException());
      return awaitBoundaryAdmission().completeHuman(pin, command, itemContinuationHandler, executionReadModel());
    });
  }

  Uni<AwaitCompletionResult> completeAwait(
      AwaitCompletionCommand command,
      AwaitItemContinuationHandler itemContinuationHandler) {
    return Uni.createFrom().deferred(() -> {
      if (!ensureQueueModeReady()) {
        return Uni.createFrom().failure(queueModeDisabledException());
      }
      return awaitBoundaryAdmission().complete(command, itemContinuationHandler);
    });
  }

  Uni<List<AwaitInteractionRecord>> queryPendingAwaitInteractions(
      String tenantId,
      String assignee,
      String group,
      String stepId,
      int limit) {
    return Uni.createFrom().deferred(() -> {
      if (!ensureQueueModeReady()) {
        return Uni.createFrom().failure(queueModeDisabledException());
      }
      String resolvedTenant = executionInputPolicy.normalizeTenant(tenantId);
      RuntimeException admissionFailure = admissionFailure(admissionRequest(
          resolvedTenant,
          ControlPlaneAdmissionOperation.QUERY_PENDING_AWAIT,
          null,
          "api",
          explicitTenant(tenantId)));
      if (admissionFailure != null) {
        return Uni.createFrom().failure(admissionFailure);
      }
      return awaitCoordinator.queryPending(resolvedTenant, assignee, group, stepId, limit <= 0 ? 100 : limit);
    });
  }

  Uni<org.pipelineframework.orchestrator.AwaitCompletionObservation> getAwaitCompletionObservation(
      String tenantId, String interactionId) {
    return Uni.createFrom().deferred(() -> executionReadModel().getAwaitCompletionObservation(tenantId, interactionId));
  }

  Uni<org.pipelineframework.orchestrator.AwaitCompletionObservationPage> queryAwaitCompletionObservations(
      String tenantId, int limit, Optional<org.pipelineframework.awaitable.AwaitCompletionCursor> cursor) {
    return Uni.createFrom().deferred(() -> executionReadModel().queryAwaitCompletionObservations(tenantId, limit, cursor));
  }

  Uni<Optional<AwaitSemanticCheckpoint>> getAwaitSemanticCheckpoint(
      String tenantId, String interactionId) {
    return Uni.createFrom().deferred(() -> executionReadModel().getAwaitSemanticCheckpoint(tenantId, interactionId));
  }

  Uni<Optional<AwaitSemanticCheckpoint>> getAwaitSemanticCheckpointByCorrelation(
      String tenantId, String correlationId) {
    return Uni.createFrom().deferred(
        () -> executionReadModel().getAwaitSemanticCheckpointByCorrelation(tenantId, correlationId));
  }

  Uni<Optional<AwaitSemanticCheckpoint>> getCurrentAwaitSemanticCheckpoint(
      String tenantId, String executionId) {
    return Uni.createFrom().deferred(() -> executionReadModel().getCurrentAwaitSemanticCheckpoint(tenantId, executionId));
  }

  Uni<AwaitSemanticSelection> getCurrentAwaitSemanticCheckpoint(
      String tenantId, String executionId, Optional<AwaitInteractionCursor> cursor) {
    return Uni.createFrom().deferred(() -> executionReadModel().getCurrentAwaitSemanticCheckpoint(tenantId, executionId, cursor));
  }

  Uni<List<AwaitSemanticCheckpoint>> getAwaitSemanticCheckpoints(
      String tenantId, String executionId, int limit) {
    return Uni.createFrom().deferred(() -> executionReadModel().getAwaitSemanticCheckpoints(tenantId, executionId, limit));
  }

  Uni<AwaitItemContinuationResult> processAwaitItemContinuation(
      AwaitItemContinuationCommand command,
      AwaitItemContinuationHandler itemContinuationHandler) {
    return Uni.createFrom().deferred(() -> {
      if (!ensureQueueModeReady()) {
        return Uni.createFrom().failure(queueModeDisabledException());
      }
      if (command == null) {
        return Uni.createFrom().failure(new IllegalArgumentException(
            "AwaitItemContinuationCommand must not be null"));
      }
      return awaitContinuations().processItemContinuation(
          command,
          itemContinuationHandler,
          saturatedDelay().toMillis());
    });
  }

  private Duration saturatedDelay() {
    PipelineOrchestratorConfig.WorkerConfig workerConfig = orchestratorConfig.worker();
    if (workerConfig == null || workerConfig.saturatedDelay() == null) {
      return Duration.ofSeconds(1);
    }
    return workerConfig.saturatedDelay();
  }

  /** Reports identity only after strict startup and an exact tenant-scoped Release lookup. */
  Uni<PipelineRuntimeIdentityObservation> runtimeIdentity(String tenantId, int loadedStepCount) {
    return Uni.createFrom().deferred(() -> {
      if (!orchestratorConfig.strictStartup() || !ensureQueueModeReady()) {
        throw new IllegalStateException("Runtime identity requires validated strict queue providers");
      }
      var compiled = releaseIdentityResolver().contract();
      if (compiled.steps().isEmpty() || loadedStepCount != compiled.steps().size()
          || !compiled.pipelineId().equals(pipelineId())) {
        throw new IllegalStateException("Loaded application does not match the compiled pipeline layout");
      }
      String expectedRelease = releaseVersion();
      return releaseRegistry.get(tenantId, compiled.pipelineId(), expectedRelease).map(found -> {
        var release = found.orElseThrow(() -> new IllegalStateException("Runtime Release is not registered"));
        if (!tenantId.equals(release.tenantId()) || !compiled.pipelineId().equals(release.pipelineId())
            || !expectedRelease.equals(release.releaseVersion()) || !compiled.contractVersion().equals(release.contractVersion())
            || !compiled.equals(release.contract())) {
          throw new IllegalStateException("Registered Release does not match actual loaded compiled Contract");
        }
        var commandStore = observationStore(commandEffectStores, "CommandEffectStore");
        var queryStore = observationStore(queryCaptureStores, "QueryCaptureStore");
        var commandMetadata = commandStore instanceof DurableStoreMetadata metadata ? metadata : null;
        var queryMetadata = queryStore instanceof DurableStoreMetadata metadata ? metadata : null;
        String commandProvider = commandMetadata != null ? commandMetadata.providerName()
            : commandStore instanceof InMemoryCommandEffectStore ? "memory" : "";
        return new PipelineRuntimeIdentityObservation(compiled.pipelineId(), compiled.contractVersion(),
            expectedRelease, true, loadedStepCount, compiled, commandProvider,
            commandStore != null && commandStore.supportsRecovery(), commandMetadata == null ? "" : commandMetadata.tableName(),
            queryStore == null ? "" : queryStore.providerName(), queryMetadata == null ? "" : queryMetadata.tableName());
      });
    });
  }

  /** Mirrors Command and Query execution's single-store rule while allowing an unused store to be absent. */
  private static <T> T observationStore(Iterable<T> stores, String storeType) {
    var candidates = stores.iterator();
    if (!candidates.hasNext()) {
      return null;
    }
    T store = candidates.next();
    if (candidates.hasNext()) {
      throw new IllegalStateException("Multiple " + storeType + " instances configured");
    }
    return store;
  }

  private TransitionPayloadCodec payloadCodec() {
    if (transitionPayloadCodec != null) {
      return transitionPayloadCodec;
    }
    TransitionPayloadCodec fallback = fallbackTransitionPayloadCodec;
    if (fallback == null) {
      synchronized (this) {
        fallback = fallbackTransitionPayloadCodec;
        if (fallback == null) {
          fallback = new JsonTransitionPayloadCodec();
          fallbackTransitionPayloadCodec = fallback;
        }
      }
    }
    return fallback;
  }

  private String pipelineId() {
    return releaseIdentityResolver().pipelineId(orchestratorConfig);
  }

  private String contractVersion() {
    return releaseIdentityResolver().contractVersion();
  }

  private String releaseVersion() {
    return releaseIdentityResolver().releaseVersion(orchestratorConfig);
  }

  private PipelineReleaseIdentityResolver releaseIdentityResolver() {
    if (releaseIdentityResolver != null) {
      return releaseIdentityResolver;
    }
    PipelineReleaseIdentityResolver fallback = fallbackReleaseIdentityResolver;
    if (fallback == null) {
      synchronized (this) {
        fallback = fallbackReleaseIdentityResolver;
        if (fallback == null) {
          fallback = new PipelineReleaseIdentityResolver();
          fallbackReleaseIdentityResolver = fallback;
        }
      }
    }
    return fallback;
  }

  private ControlPlaneAdmissionPolicy admissionPolicy() {
    if (controlPlaneAdmissionPolicy != null) {
      return controlPlaneAdmissionPolicy;
    }
    ControlPlaneAdmissionPolicy fallback = fallbackAdmissionPolicy;
    if (fallback == null) {
      synchronized (this) {
        fallback = fallbackAdmissionPolicy;
        if (fallback == null) {
          fallback = new org.pipelineframework.orchestrator.LocalControlPlaneAdmissionPolicy(orchestratorConfig);
          fallbackAdmissionPolicy = fallback;
        }
      }
    }
    return fallback;
  }

  private RuntimeException admissionFailure(ControlPlaneAdmissionRequest request) {
    ControlPlaneAdmissionDecision decision = admissionPolicy().admit(request);
    return decision.allowed() ? null : new ControlPlaneAdmissionException(decision);
  }

  private ControlPlaneAdmissionRequest admissionRequest(
      String tenantId,
      ControlPlaneAdmissionOperation operation,
      String executionId,
      String source,
      boolean explicitTenant) {
    return new ControlPlaneAdmissionRequest(
        tenantId,
        operation,
        pipelineId(),
        releaseVersion(),
        executionId,
        source,
        explicitTenant);
  }

  private ControlPlaneAdmissionRequest admissionRequest(
      String tenantId,
      ControlPlaneAdmissionOperation operation,
      String pipelineId,
      String releaseVersion,
      String executionId,
      String source,
      boolean explicitTenant) {
    return new ControlPlaneAdmissionRequest(
        tenantId,
        operation,
        pipelineId,
        releaseVersion,
        executionId,
        source,
        explicitTenant);
  }

  private static boolean explicitTenant(String tenantId) {
    return tenantId != null && !tenantId.isBlank();
  }

  private boolean ensureQueueModeReady() {
    if (orchestratorConfig.mode() != OrchestratorMode.QUEUE_ASYNC) {
      return false;
    }
    if (!queueProvidersInitialized) {
      initializeQueueProviders();
    }
    return true;
  }

  private synchronized void initializeQueueProviders() {
    if (queueProvidersInitialized) {
      return;
    }
    if (missingQueueProviders() || configuredQueueProviderNames()) {
      executionStateStore = selectExecutionStateStore(orchestratorConfig.stateProvider());
      workDispatcher = selectWorkDispatcher(orchestratorConfig.dispatcherProvider());
      deadLetterPublisher = selectDeadLetterPublisher(orchestratorConfig.dlqProvider());
    }
    executionReadModel = null;
    submissionFlow = null;
    redriveFlow = null;
    sweepFlow = null;

    List<String> providerReadinessErrors = new ArrayList<>();
    if (!executionStateStore.supportsLeaseRenewal()) {
      providerReadinessErrors.add(
          "ExecutionStateStore(" + executionStateStore.providerName() + "): live lease renewal is not supported");
    }
    if (localPagingPlan().isPresent()
        && !executionStateStore.supportsPagedProgress()) {
      providerReadinessErrors.add(
          "ExecutionStateStore(" + executionStateStore.providerName()
              + "): fenced paged progress is not supported");
    }
    executionStateStore.startupValidationError()
        .ifPresent(error -> providerReadinessErrors
            .add("ExecutionStateStore(" + executionStateStore.providerName() + "): " + error));
    workDispatcher.startupValidationError()
        .ifPresent(error -> providerReadinessErrors
            .add("WorkDispatcher(" + workDispatcher.providerName() + "): " + error));
    deadLetterPublisher.startupValidationError()
        .ifPresent(error -> providerReadinessErrors
            .add("DeadLetterPublisher(" + deadLetterPublisher.providerName() + "): " + error));
    if (!providerReadinessErrors.isEmpty()) {
      String readinessMessage = "Queue async provider startup validation failed: " + String.join("; ",
          providerReadinessErrors);
      if (orchestratorConfig.strictStartup()) {
        throw new IllegalStateException(readinessMessage);
      }
      LOG.warn(readinessMessage);
    }

    if (orchestratorConfig.strictStartup()
        && orchestratorConfig.idempotencyPolicy() == OrchestratorIdempotencyPolicy.OPTIONAL_CLIENT_KEY) {
      throw new IllegalStateException(
          "pipeline.orchestrator.idempotency-policy must be explicitly configured for queue mode when strict startup is enabled.");
    }
    queueProvidersInitialized = true;
  }

  private boolean missingQueueProviders() {
    return executionStateStore == null || workDispatcher == null || deadLetterPublisher == null;
  }

  private boolean configuredQueueProviderNames() {
    return hasText(orchestratorConfig.stateProvider())
        || hasText(orchestratorConfig.dispatcherProvider())
        || hasText(orchestratorConfig.dlqProvider());
  }

  private static boolean hasText(String value) {
    return value != null && !value.isBlank();
  }

  private static IllegalStateException queueModeDisabledException() {
    return new IllegalStateException(
        "Async queue mode is disabled. Set pipeline.orchestrator.mode=QUEUE_ASYNC.");
  }

  Uni<Void> recordAwaitItemContinuation(
      AwaitInteractionRecord interaction,
      org.pipelineframework.awaitable.AwaitUnitRecord unit,
      int aggregateStepIndex,
      ExecutionInputSnapshot continuationInput,
      List<?> segmentOutputs,
      long nowEpochMs) {
    return awaitContinuations().captureItemContinuationOutput(
        interaction,
        unit,
        aggregateStepIndex,
        continuationInput,
        segmentOutputs,
        nowEpochMs);
  }

  Uni<Void> releaseItemizedAwaitParentIfReady(
      ExecutionRecord<Object, Object> parent,
      org.pipelineframework.awaitable.AwaitUnitRecord unit,
      int aggregateStepIndex,
      long nowEpochMs) {
    return awaitContinuations().releaseParentIfReady(parent, unit, aggregateStepIndex, nowEpochMs);
  }

  org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder stepUsageRecorder() {
    return stepUsageRecorder;
  }

  private AwaitBoundaryAdmission awaitBoundaryAdmission() {
    return new AwaitBoundaryAdmission(
        orchestratorConfig,
        executionInputPolicy,
        admissionPolicy(),
        awaitCoordinator,
        awaitLiveCompletionRegistry,
        this::pipelineId,
        this::releaseVersion,
        this::segmentBoundaryLedger,
        awaitContinuations());
  }

  private ExecutionReadModel executionReadModel() {
    if (!ensureQueueModeReady()) {
      throw queueModeDisabledException();
    }
    ExecutionReadModel current = executionReadModel;
    if (current != null) {
      return current;
    }
    synchronized (this) {
      current = executionReadModel;
      if (current == null) {
        current = new ExecutionReadModel(
            orchestratorConfig,
            executionInputPolicy,
            executionStateStore,
            awaitCoordinator,
            admissionPolicy(),
            this::pipelineId,
            this::releaseVersion,
            this::payloadCodec);
        executionReadModel = current;
      }
      return current;
    }
  }

  private QueueAsyncSubmissionFlow submissionFlow() {
    if (!ensureQueueModeReady()) {
      throw queueModeDisabledException();
    }
    QueueAsyncSubmissionFlow current = submissionFlow;
    if (current != null) {
      return current;
    }
    synchronized (this) {
      current = submissionFlow;
      if (current == null) {
        current = new QueueAsyncSubmissionFlow(
            orchestratorConfig,
            executionInputPolicy,
            executionResultShapeResolver,
            executionStateStore,
            workDispatcher,
            admissionPolicy(),
            this::pipelineId,
            this::contractVersion,
            this::releaseVersion,
            this::segmentBoundaryLedger,
            this::activateLocalReleaseForSubmission,
            this::pagingPlanFor,
            command -> registeredTargets == null ? Uni.createFrom().item(command)
                : registeredTargets.pinAdmission(command), stepUsageRecorder);
        submissionFlow = current;
      }
      return current;
    }
  }

  private Optional<PipelinePagingPlan> localPagingPlan() {
    return releaseIdentityResolver().compiledContract().flatMap(PipelinePagingPlan::from);
  }

  private Uni<Optional<PipelinePagingPlan>> pagingPlanFor(PipelineRunSubmission submission) {
    if (targetsLocalContract(submission)) {
      return Uni.createFrom().item(localPagingPlan());
    }
    if (releaseRegistry == null) {
      return Uni.createFrom().failure(new IllegalStateException(
          "submitted release contract is unavailable for paging validation"));
    }
    return releaseRegistry.get(
            submission.tenantId(), submission.pipelineId(), submission.releaseVersion())
        .onItem().transform(release -> {
          if (release.isEmpty() || release.orElseThrow().contract() == null) {
            throw new IllegalStateException(
                "submitted release contract is unavailable for paging validation: "
                    + submission.pipelineId() + ":" + submission.releaseVersion());
          }
          var pinned = release.orElseThrow();
          if (!submission.contractVersion().equals(pinned.contractVersion())) {
            throw new IllegalStateException(
                "submitted contract version does not match the pinned release contract");
          }
          return PipelinePagingPlan.from(pinned.contract());
        });
  }

  private boolean targetsLocalContract(PipelineRunSubmission submission) {
    var controlPlane = orchestratorConfig.controlPlane();
    if (controlPlane != null && controlPlane.enabled() && controlPlane.requireRemoteWorker()
        && releaseIdentityResolver().compiledContract().isEmpty()) {
      return false;
    }
    return pipelineId().equals(submission.pipelineId())
        && contractVersion().equals(submission.contractVersion())
        && releaseVersion().equals(submission.releaseVersion());
  }

  private Uni<Void> activateLocalReleaseForSubmission(PipelineRunSubmission submission) {
    if (localReleaseActivation == null) {
      return Uni.createFrom().voidItem();
    }
    return localReleaseActivation.activateForCurrentRelease(
        submission.tenantId(),
        submission.pipelineId(),
        submission.contractVersion(),
        submission.releaseVersion());
  }

  private QueueAsyncRedriveFlow redriveFlow() {
    if (!ensureQueueModeReady()) {
      throw queueModeDisabledException();
    }
    QueueAsyncRedriveFlow current = redriveFlow;
    if (current != null) {
      return current;
    }
    synchronized (this) {
      current = redriveFlow;
      if (current == null) {
        current = new QueueAsyncRedriveFlow(
            orchestratorConfig,
            executionInputPolicy,
            executionStateStore,
            workDispatcher,
            admissionPolicy(),
            this::pipelineId,
            this::releaseVersion);
        redriveFlow = current;
      }
      return current;
    }
  }

  private QueueAsyncSweepFlow sweepFlow() {
    QueueAsyncSweepFlow current = sweepFlow;
    if (current != null) {
      return current;
    }
    synchronized (this) {
      current = sweepFlow;
      if (current == null) {
        current = new QueueAsyncSweepFlow(
            orchestratorConfig,
            executionStateStore,
            workDispatcher,
            new AwaitTimeoutFlow(awaitCoordinator, executionStateStore, this::segmentBoundaryLedger),
            maintenanceHoldFlow());
        sweepFlow = current;
      }
      return current;
    }
  }

  QueueAsyncMaintenanceHoldFlow maintenanceHoldFlow() {
    if (maintenanceHoldFlow == null && maintenanceHoldFlows != null
        && !maintenanceHoldFlows.isUnsatisfied() && !maintenanceHoldFlows.isAmbiguous()) {
      maintenanceHoldFlow = maintenanceHoldFlows.get();
    }
    if (maintenanceHoldFlow != null) maintenanceHoldFlow.bindExecutionStateStore(executionStateStore);
    return maintenanceHoldFlow;
  }

  Uni<QueueAsyncMaintenanceHoldFlow> readyMaintenanceHoldFlow() {
    if (!ensureQueueModeReady()) return Uni.createFrom().failure(queueModeDisabledException());
    QueueAsyncMaintenanceHoldFlow flow = maintenanceHoldFlow();
    return flow == null ? Uni.createFrom().failure(new IllegalStateException("Proactive maintenance hold flow is not configured")) : Uni.createFrom().item(flow);
  }

  private AwaitContinuations awaitContinuations() {
    AwaitContinuations current = awaitContinuations;
    if (current != null) {
      return current;
    }
    synchronized (this) {
      current = awaitContinuations;
      if (current == null) {
        current = new AwaitContinuations(executionStateStore, workDispatcher, awaitCoordinator,
            transitionWorkerExecutor, this::segmentBoundaryLedger, this::recordAwaitLifecycle,
            this::payloadCodec, admissionPolicy(), stepUsageRecorder);
        awaitContinuations = current;
      }
      return current;
    }
  }

  private QueueAsyncSegmentPipeline segmentPipeline() {
    return new QueueAsyncSegmentPipeline(orchestratorConfig, executionStateStore, workDispatcher,
        awaitCoordinator, transitionWorkerExecutor, admissionPolicy(), this::payloadCodec,
        this::segmentBoundaryLedger, this::saturatedDelay, this::pipelineStepCountFor,
        new SegmentCommitEffects(executionStateStore, workDispatcher, deadLetterPublisher,
            awaitCoordinator, executionFailureHandler, this::segmentBoundaryLedger, awaitContinuations(),
            new TerminalPublicationBoundary(checkpointPublicationService, objectPublishCompletionService,
                this::payloadCodec, this::segmentBoundaryLedger),
            this::recordAwaitLifecycle),
        queueWorkerId, stepUsageRecorder).withMaintenanceHoldFlow(maintenanceHoldFlow());
  }

  /** Local optimization only; the remote worker owns its generated execution order. */
  java.util.OptionalInt pipelineStepCountFor(ExecutionRecord<?, ?> execution) {
    var controlPlane = orchestratorConfig.controlPlane();
    if (controlPlane != null && controlPlane.enabled() && controlPlane.requireRemoteWorker()) {
      return java.util.OptionalInt.empty();
    }
    if (!pipelineId().equals(execution.pipelineId())
        || !contractVersion().equals(execution.contractVersion())
        || !releaseVersion().equals(execution.releaseVersion())) {
      return java.util.OptionalInt.empty();
    }
    return java.util.OptionalInt.of(pipelineStepCount.getAsInt());
  }

  private int loadPipelineStepCount() {
    return PipelineOrderResourceLoader.loadOrder()
        .filter(order -> !order.isEmpty())
        .map(List::size)
        .or(() -> releaseIdentityResolver == null
            ? java.util.Optional.empty()
            : releaseIdentityResolver.compiledContract()
                .filter(PolyglotStepAutoWirer::isClassFreeContract)
                .map(contract -> contract.steps().size()))
        .orElseThrow(() -> new IllegalStateException(
            "Pipeline order metadata is required to resolve a terminal queue segment"));
  }

  private SegmentBoundaryLedger segmentBoundaryLedger() {
    return segmentBoundaryLedger == null ? new SegmentBoundaryLedger() : segmentBoundaryLedger;
  }

  private void recordAwaitLifecycle(AwaitReplayLifecycleEvent lifecycleEvent) {
    if (telemetry != null) {
      try {
        telemetry.recordAwaitLifecycle(lifecycleEvent);
      } catch (Exception e) {
        LOG.warnf(e, "Failed to record await lifecycle event: %s",
            lifecycleEvent == null ? "<null>" : lifecycleEvent.eventName());
      }
    }
  }

  private ExecutionStateStore selectExecutionStateStore(String providerName) {
    return executionStateStores.stream()
        .filter(store -> providerMatches(store.providerName(), providerName))
        .sorted((left, right) -> Integer.compare(right.priority(), left.priority()))
        .findFirst()
        .orElseThrow(() -> new IllegalStateException(
            "No ExecutionStateStore provider found for '" + providerName + "'"));
  }

  private WorkDispatcher selectWorkDispatcher(String providerName) {
    return workDispatchers.stream()
        .filter(dispatcher -> providerMatches(dispatcher.providerName(), providerName))
        .sorted((left, right) -> Integer.compare(right.priority(), left.priority()))
        .findFirst()
        .orElseThrow(() -> new IllegalStateException(
            "No WorkDispatcher provider found for '" + providerName + "'"));
  }

  private DeadLetterPublisher selectDeadLetterPublisher(String providerName) {
    return deadLetterPublishers.stream()
        .filter(publisher -> providerMatches(publisher.providerName(), providerName))
        .sorted((left, right) -> Integer.compare(right.priority(), left.priority()))
        .findFirst()
        .orElseThrow(() -> new IllegalStateException(
            "No DeadLetterPublisher provider found for '" + providerName + "'"));
  }

  private static boolean providerMatches(String availableName, String configuredName) {
    if (configuredName == null || configuredName.isBlank()) {
      return true;
    }
    return configuredName.equalsIgnoreCase(availableName);
  }

}
