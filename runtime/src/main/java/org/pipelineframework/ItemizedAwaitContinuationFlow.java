package org.pipelineframework;

import java.time.Duration;
import java.util.List;
import java.util.ArrayList;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.CompositeException;
import org.pipelineframework.awaitable.AwaitCoordinator;
import org.pipelineframework.awaitable.AwaitInteractionRecord;
import org.pipelineframework.awaitable.AwaitInteractionStatus;
import org.pipelineframework.awaitable.AwaitTelemetry;
import org.pipelineframework.awaitable.AwaitUnitRecord;
import org.pipelineframework.awaitable.AwaitUnitStatus;
import org.pipelineframework.orchestrator.CreateExecutionResult;
import org.pipelineframework.orchestrator.AwaitItemContinuationCommand;
import org.pipelineframework.orchestrator.AwaitItemContinuationResult;
import org.pipelineframework.orchestrator.ExecutionCreateCommand;
import org.pipelineframework.orchestrator.ExecutionInputSnapshot;
import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionResultShape;
import org.pipelineframework.orchestrator.ExecutionStateStore;
import org.pipelineframework.orchestrator.ExecutionStatus;
import org.pipelineframework.orchestrator.ExecutionWorkItem;
import org.pipelineframework.orchestrator.TransitionWorkerExecutor;
import org.pipelineframework.orchestrator.WorkDispatcher;
import org.pipelineframework.orchestrator.TransitionPayloadCodec;
import org.pipelineframework.orchestrator.controlplane.SegmentBoundaryLedger;
import org.pipelineframework.telemetry.AwaitReplayLifecycleEvent;

class ItemizedAwaitContinuationFlow {

  private static final int MAX_ATTEMPTS = 3;
  private static final long RETRY_BASE_MS = 100L;

  private final ExecutionStateStore executionStateStore;
  private final WorkDispatcher workDispatcher;
  private final AwaitCoordinator awaitCoordinator;
  private final TransitionWorkerExecutor transitionWorkerExecutor;
  private final Supplier<SegmentBoundaryLedger> segmentBoundaryLedger;
  private final Consumer<AwaitReplayLifecycleEvent> lifecycleRecorder;
  private final AwaitContinuationPlanner planner;
  private final ItemContinuationClaims claims;
  private final Supplier<TransitionPayloadCodec> payloadCodec;
  private final org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy admissionPolicy;
  private final org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder stepUsageRecorder;

  ItemizedAwaitContinuationFlow(
      ExecutionStateStore executionStateStore,
      WorkDispatcher workDispatcher,
      AwaitCoordinator awaitCoordinator,
      TransitionWorkerExecutor transitionWorkerExecutor,
      Supplier<SegmentBoundaryLedger> segmentBoundaryLedger,
      Consumer<AwaitReplayLifecycleEvent> lifecycleRecorder,
      AwaitContinuationPlanner planner,
      ItemContinuationClaims claims) {
    this(
        executionStateStore,
        workDispatcher,
        awaitCoordinator,
        transitionWorkerExecutor,
        segmentBoundaryLedger,
        lifecycleRecorder,
        planner,
        claims,
        org.pipelineframework.orchestrator.JsonTransitionPayloadCodec::new,
        null,
        null);
  }

  ItemizedAwaitContinuationFlow(
      ExecutionStateStore executionStateStore,
      WorkDispatcher workDispatcher,
      AwaitCoordinator awaitCoordinator,
      TransitionWorkerExecutor transitionWorkerExecutor,
      Supplier<SegmentBoundaryLedger> segmentBoundaryLedger,
      Consumer<AwaitReplayLifecycleEvent> lifecycleRecorder,
      AwaitContinuationPlanner planner,
      ItemContinuationClaims claims,
      Supplier<TransitionPayloadCodec> payloadCodec) {
    this(
        executionStateStore,
        workDispatcher,
        awaitCoordinator,
        transitionWorkerExecutor,
        segmentBoundaryLedger,
        lifecycleRecorder,
        planner,
        claims,
        payloadCodec,
        null,
        null);
  }

  ItemizedAwaitContinuationFlow(
      ExecutionStateStore executionStateStore,
      WorkDispatcher workDispatcher,
      AwaitCoordinator awaitCoordinator,
      TransitionWorkerExecutor transitionWorkerExecutor,
      Supplier<SegmentBoundaryLedger> segmentBoundaryLedger,
      Consumer<AwaitReplayLifecycleEvent> lifecycleRecorder,
      AwaitContinuationPlanner planner,
      ItemContinuationClaims claims,
      Supplier<TransitionPayloadCodec> payloadCodec,
      org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy admissionPolicy,
      org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder stepUsageRecorder) {
    this.executionStateStore = executionStateStore;
    this.workDispatcher = workDispatcher;
    this.awaitCoordinator = awaitCoordinator;
    this.transitionWorkerExecutor = transitionWorkerExecutor;
    this.segmentBoundaryLedger = segmentBoundaryLedger;
    this.lifecycleRecorder = lifecycleRecorder;
    this.planner = planner;
    this.claims = claims;
    this.payloadCodec = payloadCodec;
    this.admissionPolicy = admissionPolicy;
    this.stepUsageRecorder = stepUsageRecorder;
  }

  Uni<Void> afterRecordedCompletion(
      AwaitInteractionRecord record,
      AwaitUnitRecord unit,
      AwaitItemContinuationHandler itemContinuationHandler,
      long nowEpochMs) {
    if (record == null || unit == null || !unit.dispatchComplete()) {
      telemetry().recordEarlyCompletionHeld(record, unit);
      return Uni.createFrom().voidItem();
    }
    Uni<Optional<ExecutionRecord<Object, Object>>> parentLookup =
        executionStateStore.getExecution(record.tenantId(), record.executionId());
    if (parentLookup == null) {
      telemetry().recordEarlyCompletionHeld(record, unit);
      return Uni.createFrom().voidItem();
    }
    return parentLookup
        .onItem().transform(parent -> planner.afterRecordedCompletion(record, unit, parent))
        .onItem().transformToUni(plan -> interpretAfterRecordedCompletion(plan, itemContinuationHandler, nowEpochMs));
  }

  Uni<Void> afterParentWaiting(
      ExecutionRecord<Object, Object> parent,
      AwaitUnitRecord unit,
      int suspendedStepIndex,
      AwaitItemContinuationHandler itemContinuationHandler,
      long nowEpochMs) {
    AwaitContinuationPlan plan = planner.afterParentWaiting(parent, unit, suspendedStepIndex);
    if (plan instanceof AwaitContinuationPlan.DispatchItemContinuations dispatch) {
      Uni<Void> dispatched = dispatchCompletedItemContinuations(
          dispatch.parent(),
          dispatch.unit(),
          itemContinuationHandler,
          nowEpochMs);
      return unit.status() == AwaitUnitStatus.COMPLETED
          ? dispatched.chain(() -> itemContinuationHandler.releaseAwaitParentIfReady(
              dispatch.parent(),
              dispatch.unit(),
              dispatch.nextStepIndex(),
              nowEpochMs))
          : dispatched;
    }
    return Uni.createFrom().voidItem();
  }

  Uni<Void> captureOutput(
      AwaitInteractionRecord interaction,
      AwaitUnitRecord unit,
      int aggregateStepIndex,
      ExecutionInputSnapshot continuationInput,
      List<?> segmentOutputs,
      long nowEpochMs) {
    if (!AwaitContinuationPlanner.usesItemContinuations(interaction, unit)) {
      return Uni.createFrom().voidItem();
    }
    return executionStateStore.getExecution(interaction.tenantId(), interaction.executionId())
        .onItem().transformToUni(parent -> {
          if (parent.isEmpty()) {
            return Uni.createFrom().voidItem();
          }
          AwaitContinuationPlan.RecordItemOutput plan =
              (AwaitContinuationPlan.RecordItemOutput) planner.recordItemOutput(
                  parent.get(),
                  unit,
                  interaction,
                  aggregateStepIndex,
                  continuationInput,
                  segmentOutputs);
          return captureOutput(plan, nowEpochMs);
        });
  }

  Uni<Void> releaseParentIfReady(
      ExecutionRecord<Object, Object> parent,
      AwaitUnitRecord unit,
      int aggregateStepIndex,
      long nowEpochMs) {
    if (parent == null || unit == null || !AwaitContinuationPlanner.usesItemContinuations(unit)
        || !unit.dispatchComplete() || unit.expectedItemCount() == null) {
      return Uni.createFrom().voidItem();
    }
    return awaitCoordinator.getUnit(parent.tenantId(), unit.unitId())
        .onItem().transformToUni(currentUnit -> {
          if (!allExternalItemCompletionsDurablyCompleted(currentUnit)) {
            return Uni.createFrom().voidItem();
          }
          if (!currentUnit.hasContinuationCompletionFacts()
              || allItemContinuationsDurablyCompleted(currentUnit)) {
            return releaseParentFromDurableChildren(parent, currentUnit, aggregateStepIndex, nowEpochMs);
          }
          if (!claims.claimReconciliation(parent, currentUnit)) {
            return Uni.createFrom().voidItem();
          }
          return reconcileMissingContinuationFacts(parent, currentUnit, aggregateStepIndex, nowEpochMs)
              .onTermination().invoke(() -> claims.releaseReconciliation(parent, currentUnit));
        });
  }

  private static boolean allItemContinuationsDurablyCompleted(AwaitUnitRecord unit) {
    return allExternalItemCompletionsDurablyCompleted(unit)
        && unit.hasContinuationCompletionFacts()
        && unit.completedContinuationItemCount() >= unit.expectedItemCount();
  }

  private static boolean allExternalItemCompletionsDurablyCompleted(AwaitUnitRecord unit) {
    return unit != null
        && unit.dispatchComplete()
        && unit.expectedItemCount() != null
        && unit.completedItemCount() >= unit.expectedItemCount();
  }

  private Uni<Void> reconcileMissingContinuationFacts(
      ExecutionRecord<Object, Object> parent,
      AwaitUnitRecord unit,
      int aggregateStepIndex,
      long nowEpochMs) {
    return executionStateStore.getExecutionsByKey(parent.tenantId(), childExecutionKeys(parent, unit))
        .onItem().transformToUni(children -> recordMissingContinuationFacts(
            parent, unit, children, 0, nowEpochMs)
            .onItem().transformToUni(reconciled -> allItemContinuationsDurablyCompleted(reconciled)
                ? releaseParentFromChildren(parent, reconciled, aggregateStepIndex, children, nowEpochMs)
                : Uni.createFrom().voidItem()));
  }

  private Uni<AwaitUnitRecord> recordMissingContinuationFacts(
      ExecutionRecord<Object, Object> parent,
      AwaitUnitRecord unit,
      List<Optional<ExecutionRecord<Object, Object>>> children,
      int itemIndex,
      long nowEpochMs) {
    if (itemIndex >= children.size()) {
      return Uni.createFrom().item(unit);
    }
    Optional<ExecutionRecord<Object, Object>> child = children.get(itemIndex);
    if (child.isPresent() && child.get().status() == ExecutionStatus.SUCCEEDED
        && !unit.hasContinuationCompletionFact(itemIndex)) {
      return awaitCoordinator.recordItemContinuationCompleted(
              parent.tenantId(), unit.unitId(), itemIndex, nowEpochMs)
          .onItem().transformToUni(updated -> recordMissingContinuationFacts(
              parent, updated, children, itemIndex + 1, nowEpochMs));
    }
    return recordMissingContinuationFacts(parent, unit, children, itemIndex + 1, nowEpochMs);
  }

  private Uni<Void> releaseParentFromDurableChildren(
      ExecutionRecord<Object, Object> parent,
      AwaitUnitRecord unit,
      int aggregateStepIndex,
      long nowEpochMs) {
    return executionStateStore.getExecutionsByKey(parent.tenantId(), childExecutionKeys(parent, unit))
        .onItem().transformToUni(children -> releaseParentFromChildren(
            parent, unit, aggregateStepIndex, children, nowEpochMs));
  }

  private Uni<Void> releaseParentFromChildren(
      ExecutionRecord<Object, Object> parent,
      AwaitUnitRecord unit,
      int aggregateStepIndex,
      List<Optional<ExecutionRecord<Object, Object>>> children,
      long nowEpochMs) {
    AwaitContinuationPlan plan = planner.releaseItemizedParent(
        parent, unit, aggregateStepIndex, children, payloadCodec.get());
    if (plan instanceof AwaitContinuationPlan.ReleaseItemizedParent release) {
      return releaseParent(release.release(), nowEpochMs);
    }
    return Uni.createFrom().voidItem();
  }

  private static List<String> childExecutionKeys(
      ExecutionRecord<Object, Object> parent,
      AwaitUnitRecord unit) {
    List<String> keys = new java.util.ArrayList<>(unit.expectedItemCount());
    for (int index = 0; index < unit.expectedItemCount(); index++) {
      keys.add(ItemContinuationKey.from(parent, unit, index).childExecutionKey());
    }
    return List.copyOf(keys);
  }

  private Uni<Void> interpretAfterRecordedCompletion(
      AwaitContinuationPlan plan,
      AwaitItemContinuationHandler itemContinuationHandler,
      long nowEpochMs) {
    if (plan instanceof AwaitContinuationPlan.HoldCompletion held) {
      telemetry().recordEarlyCompletionHeld(held.interaction(), held.unit());
      return Uni.createFrom().voidItem();
    }
    if (plan instanceof AwaitContinuationPlan.DispatchItemContinuations dispatch) {
      return dispatchCompletedItemContinuations(
          dispatch.parent(),
          dispatch.unit(),
          itemContinuationHandler,
          nowEpochMs);
    }
    return Uni.createFrom().voidItem();
  }

  private Uni<Void> dispatchCompletedItemContinuations(
      ExecutionRecord<Object, Object> parent,
      AwaitUnitRecord unit,
      AwaitItemContinuationHandler itemContinuationHandler,
      long nowEpochMs) {
    if (parent == null || unit == null || !AwaitContinuationPlanner.usesItemContinuations(unit) || !unit.dispatchComplete()
        || itemContinuationHandler == AwaitContinuations.NOOP_ITEM_CONTINUATION_HANDLER) {
      return Uni.createFrom().voidItem();
    }
    return awaitCoordinator.findByUnit(parent.tenantId(), unit.unitId())
        .onItem().transformToMulti(records -> Multi.createFrom().iterable(records))
        .select().where(record -> record.itemInteraction()
            && record.itemIndex() != null
            && record.status() == AwaitInteractionStatus.COMPLETED)
        .onItem().transformToUniAndConcatenate(record -> processResolved(
                command(record, 1, nowEpochMs), record, unit, itemContinuationHandler, 1L)
            .onItem().transformToUni(result -> recordWorkDisposition(result, 1L)))
        .collect().last()
        .replaceWithVoid();
  }

  Uni<AwaitItemContinuationResult> processOne(
      AwaitItemContinuationCommand command,
      AwaitItemContinuationHandler itemContinuationHandler,
      long saturatedDelayMs) {
    if (itemContinuationHandler == null
        || itemContinuationHandler == AwaitContinuations.NOOP_ITEM_CONTINUATION_HANDLER) {
      return Uni.createFrom().item(AwaitItemContinuationResult.notReady(command));
    }
    return awaitCoordinator.getUnit(command.tenantId(), command.unitId())
        .onItem().transformToUni(unit -> !unit.dispatchComplete()
            ? Uni.createFrom().item(AwaitItemContinuationResult.notReady(command))
            : awaitCoordinator.findByUnit(command.tenantId(), command.unitId())
            .onItem().transformToUni(records -> matchingInteraction(command, records)
                .map(record -> awaitCoordinator.recordCompletion(record, command.nowEpochMs())
                    .chain(completedUnit -> processResolved(
                        command, record, completedUnit, itemContinuationHandler, saturatedDelayMs)))
                .orElseGet(() -> Uni.createFrom().item(AwaitItemContinuationResult.notReady(command)))))
        .onItem().transformToUni(result -> recordWorkDisposition(result, saturatedDelayMs));
  }

  Uni<Void> sweepDue(
      long nowEpochMs,
      int limit,
      AwaitItemContinuationHandler itemContinuationHandler,
      long saturatedDelayMs) {
    return sweepDue(nowEpochMs, limit, command -> processOne(command, itemContinuationHandler, saturatedDelayMs));
  }

  Uni<Void> sweepDue(long nowEpochMs, int limit,
      org.pipelineframework.orchestrator.AwaitItemContinuationDispatcher dispatcher) {
    return awaitCoordinator.findDueItemContinuations(nowEpochMs, limit)
        .onItem().transformToUni(commands -> {
          List<Throwable> failures = new ArrayList<>();
          return Multi.createFrom().iterable(commands)
              .onItem().transformToUniAndConcatenate(command -> Uni.createFrom()
                  .deferred(() -> dispatcher.dispatch(command))
                  .onFailure().invoke(failures::add)
                  .onFailure().recoverWithNull())
              .collect().last().replaceWithVoid()
              // Attempt the whole bounded page, then retain the sweep failure for host retry.
              // Dispatch failures never authorize local continuation scheduling or execution.
              .chain(() -> failures.isEmpty() ? Uni.createFrom().voidItem()
                  : Uni.createFrom().failure(new CompositeException(failures)));
        });
  }

  private Uni<AwaitItemContinuationResult> recordWorkDisposition(
      AwaitItemContinuationResult result,
      long saturatedDelayMs) {
    return switch (result.disposition()) {
      case COMPLETED, ALREADY_COMPLETED, TERMINAL_FAILURE -> awaitCoordinator
          .completeItemContinuation(result.command())
          .replaceWith(result);
      case NOT_READY -> awaitCoordinator.rescheduleItemContinuation(
              result.command(),
              result.command().attempt(),
              result.command().nowEpochMs() + Math.max(1L, saturatedDelayMs))
          .replaceWith(result);
      case RETRY -> awaitCoordinator.rescheduleItemContinuation(
              result.command(),
              result.retryConsumesAttempt()
                  ? result.command().attempt() + 1
                  : result.command().attempt(),
              result.retryAtEpochMs())
          .replaceWith(result);
    };
  }

  Uni<AwaitItemContinuationResult> processResolved(
      AwaitItemContinuationCommand command,
      AwaitInteractionRecord record,
      AwaitUnitRecord unit,
      AwaitItemContinuationHandler itemContinuationHandler,
      long saturatedDelayMs) {
    planner.validateItemIndex(record, unit);
    if (!AwaitContinuationPlanner.usesItemContinuations(record, unit)) {
      return Uni.createFrom().item(AwaitItemContinuationResult.alreadyCompleted(command));
    }
    if (unit.hasContinuationCompletionFact(command.itemIndex())) {
      return reconcileParentRelease(command, record, unit, itemContinuationHandler);
    }
    ItemContinuationKey key = new ItemContinuationKey(
        record.tenantId(), record.executionId(), record.executionId(), record.unitId(), record.itemIndex());
    if (!claims.claimDispatch(key)) {
      return Uni.createFrom().item(AwaitItemContinuationResult.notReady(command));
    }
    AtomicBoolean keepClaim = new AtomicBoolean(false);
    return Uni.createFrom().deferred(() -> executionStateStore.getExecution(record.tenantId(), record.executionId())
        .chain(parentOpt -> {
          if (!planner.itemContinuationReady(parentOpt, unit)) {
            return Uni.createFrom().item(AwaitItemContinuationResult.notReady(command));
          }
          ExecutionRecord<Object, Object> parent = parentOpt.orElseThrow();
          return executionStateStore.getExecutionByKey(
                  record.tenantId(), ItemContinuationKey.from(parent, unit, record).childExecutionKey())
              .chain(child -> {
                if (child.isPresent() && child.orElseThrow().status() == ExecutionStatus.SUCCEEDED) {
                  return awaitCoordinator.recordItemContinuationCompleted(
                          record.tenantId(), unit.unitId(), record.itemIndex(), command.nowEpochMs())
                      .chain(completedUnit -> reconcileParentRelease(
                          command, record, completedUnit, itemContinuationHandler));
                }
                return executeNewItemContinuation(
                    key, command, record, unit, parent, itemContinuationHandler, saturatedDelayMs);
              });
        }))
        .onItem().invoke(result -> {
          if (result != null && result.successful()) {
            keepClaim.set(true);
          }
        })
        .onTermination().invoke(() -> {
          if (!keepClaim.get()) {
            claims.releaseDispatch(key);
          }
        });
  }

  private Uni<AwaitItemContinuationResult> executeNewItemContinuation(
      ItemContinuationKey key,
      AwaitItemContinuationCommand command,
      AwaitInteractionRecord record,
      AwaitUnitRecord unit,
      ExecutionRecord<Object, Object> parent,
      AwaitItemContinuationHandler itemContinuationHandler,
      long saturatedDelayMs) {
    Optional<TransitionWorkerExecutor.TransitionAdmission> admission = transitionWorkerExecutor.tryAdmit();
    if (admission.isEmpty()) {
      return Uni.createFrom().item(AwaitItemContinuationResult.retryWithoutConsumingAttempt(
          command, command.nowEpochMs() + Math.max(1L, saturatedDelayMs)));
    }
    TransitionWorkerExecutor.TransitionAdmission permit = admission.orElseThrow();
    AtomicReference<org.pipelineframework.orchestrator.ControlPlaneTransitionPermit> tenantPermitRef =
        new AtomicReference<>();
    return Uni.createFrom().deferred(() -> {
      Uni<org.pipelineframework.orchestrator.ControlPlaneTransitionAdmission> tenantAdmissionUni =
          admissionPolicy == null
              ? Uni.createFrom().item(org.pipelineframework.orchestrator.ControlPlaneTransitionAdmission.admitted(
                  org.pipelineframework.orchestrator.ControlPlaneTransitionPermit.noop()))
              : org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy.admitTransitionOrFallback(
                  admissionPolicy,
                  new org.pipelineframework.orchestrator.ControlPlaneAdmissionRequest(
                      record.tenantId(),
                      org.pipelineframework.orchestrator.ControlPlaneAdmissionOperation.PROCESS_WORK_ITEM,
                      null,
                      null,
                      record.executionId(),
                      "await-item-continuation",
                      true));
      return tenantAdmissionUni.chain(tenantAdmission -> {
        if (!tenantAdmission.decision().allowed()) {
          String code = tenantAdmission.decision().errorCode();
          if (org.pipelineframework.orchestrator.ControlPlaneRejectionCode.isTransientDeferral(code)) {
            return Uni.createFrom().item(AwaitItemContinuationResult.retryWithoutConsumingAttempt(
                command, command.nowEpochMs() + Math.max(1L, saturatedDelayMs)));
          }
          org.pipelineframework.orchestrator.ControlPlaneAdmissionException denied =
              new org.pipelineframework.orchestrator.ControlPlaneAdmissionException(tenantAdmission.decision());
          return failParentAfterContinuationError(
                  new AwaitContinuationPlan.FailParent(record, denied, command.attempt()),
                  command.nowEpochMs())
              .replaceWith(AwaitItemContinuationResult.terminalFailure(command, denied));
        }
        tenantPermitRef.set(tenantAdmission.permit());
        long startNanos = System.nanoTime();
        AtomicInteger effectiveMaxAttemptsRef = new AtomicInteger(MAX_ATTEMPTS);
        Uni<AwaitItemContinuationResult> executeContinuation = Uni.createFrom().deferred(() -> {
          Uni<Integer> maxAttemptsUni = stepUsageRecorder == null
              ? Uni.createFrom().item(MAX_ATTEMPTS)
              : stepUsageRecorder.effectiveMaxRetriesPerStepAsync(record.tenantId(), MAX_ATTEMPTS - 1)
                  .map(retries -> Math.max(1, Math.min(MAX_ATTEMPTS, retries + 1)));
          Uni<java.util.OptionalInt> maxStepsUni = stepUsageRecorder == null
              ? Uni.createFrom().item(java.util.OptionalInt.empty())
              : stepUsageRecorder.effectiveMaxStepsPerExecutionAsync(record.tenantId());
          return Uni.combine().all().unis(maxAttemptsUni, maxStepsUni).asTuple().chain(limits -> {
            int effectiveMaxAttempts = limits.getItem1();
            effectiveMaxAttemptsRef.set(effectiveMaxAttempts);
            java.util.OptionalInt maxSteps = limits.getItem2();
            return reserveParentTransitionIfBounded(parent, maxSteps, command).chain(earlyResult -> {
              if (earlyResult.isPresent()) {
                return Uni.createFrom().item(earlyResult.orElseThrow());
              }
              return itemContinuationHandler.continueAwaitItem(
                      record, unit, record.stepIndex() + 1, Optional.of(parent), command.nowEpochMs())
                  .replaceWith(AwaitItemContinuationResult.completed(command));
            });
          });
        });
        Uni<AwaitItemContinuationResult> boundedWork = tenantAdmission.permit().maxActiveDuration()
            .map(limit -> executeContinuation.ifNoItem().after(limit).failWith(() -> new IllegalStateException(
                "Await item continuation exceeded distributed admission lease limit " + limit
                    + " for execution " + record.executionId())))
            .orElse(executeContinuation);
        return boundedWork
            .chain(result -> {
              if (!result.successful()) {
                return Uni.createFrom().item(result);
              }
              return recordItemStepUsage(
                      parent, record, unit, command, startNanos,
                      org.pipelineframework.orchestrator.StepUsageStatus.COMPLETED, 0L, 0L)
                  .ifNoItem().after(Duration.ofSeconds(5)).recoverWithItem((Void) null)
                  .replaceWith(result);
            })
            .onFailure().recoverWithUni(failure -> {
              boolean nonRetryable = failure instanceof org.pipelineframework.orchestrator.TransitionPayloadTooLargeException
                  || failure instanceof org.pipelineframework.orchestrator.ControlPlaneAdmissionException;
              org.pipelineframework.orchestrator.StepUsageStatus failStatus = itemFailureStatus(failure);
              var tooLarge = SegmentPerimeterGuard.payloadTooLargeException(failure);
              long requestPayloadBytes = tooLarge
                  .filter(ex -> "dispatch".equals(ex.boundary()))
                  .map(org.pipelineframework.orchestrator.TransitionPayloadTooLargeException::actualBytes)
                  .orElse(0L);
              long responsePayloadBytes = tooLarge
                  .filter(ex -> !"dispatch".equals(ex.boundary()))
                  .map(org.pipelineframework.orchestrator.TransitionPayloadTooLargeException::actualBytes)
                  .orElse(0L);
              Uni<Void> recordUsage = executionStateStore.getExecution(record.tenantId(), record.executionId())
                  .onFailure().recoverWithItem(Optional.empty())
                  .chain(parentOpt -> parentOpt.or(() -> Optional.of(parent))
                      .map(p -> recordItemStepUsage(
                          p, record, unit, command, startNanos, failStatus, requestPayloadBytes, responsePayloadBytes))
                      .orElseGet(() -> Uni.createFrom().voidItem()))
                  .ifNoItem().after(Duration.ofSeconds(5)).recoverWithItem((Void) null)
                  .onFailure().recoverWithItem((Void) null);
              int effectiveMaxAttempts = effectiveMaxAttemptsRef.get();
              return recordUsage.chain(() -> (!nonRetryable && command.attempt() < effectiveMaxAttempts)
                  ? Uni.createFrom().item(AwaitItemContinuationResult.retry(
                      command, command.nowEpochMs() + retryDelayMs(command.attempt()), failure))
                  : failParentAfterContinuationError(
                      new AwaitContinuationPlan.FailParent(record, failure, command.attempt()),
                      command.nowEpochMs())
                      .replaceWith(AwaitItemContinuationResult.terminalFailure(command, failure)));
            });
      });
    }).onTermination().invoke(() -> {
      permit.close();
      org.pipelineframework.orchestrator.ControlPlaneTransitionPermit tp = tenantPermitRef.getAndSet(null);
      if (tp != null) {
        tp.close();
      }
    });
  }

  private Uni<Optional<AwaitItemContinuationResult>> reserveParentTransitionIfBounded(
      ExecutionRecord<Object, Object> parent,
      java.util.OptionalInt maxSteps,
      AwaitItemContinuationCommand command) {
    if (maxSteps.isEmpty()) {
      return Uni.createFrom().item(Optional.empty());
    }
    int limit = maxSteps.getAsInt();
    if (executionStateStore instanceof org.pipelineframework.orchestrator.ExecutionTransitionBudgetStore budgetStore) {
      return budgetStore.tryReserveWaitingExternalTransition(
              parent.tenantId(), parent.executionId(), limit, command.nowEpochMs())
          .chain(reserved -> {
            if (Boolean.TRUE.equals(reserved)) {
              return Uni.createFrom().item(Optional.<AwaitItemContinuationResult>empty());
            }
            return executionStateStore.getExecution(parent.tenantId(), parent.executionId())
                .map(latestOpt -> {
                  if (latestOpt.isEmpty() || latestOpt.orElseThrow().status() != ExecutionStatus.WAITING_EXTERNAL) {
                    return Optional.of(AwaitItemContinuationResult.notReady(command));
                  }
                  throw new org.pipelineframework.orchestrator.ControlPlaneAdmissionException(
                      org.pipelineframework.orchestrator.ControlPlaneAdmissionDecision.deny(
                          org.pipelineframework.orchestrator.ControlPlaneRejectionCode.EXECUTION_MAX_STEPS_EXCEEDED,
                          "Execution '" + parent.executionId() + "' exceeded maxStepsPerExecution " + limit));
                });
          });
    }
    if (parent.executedTransitions() + 1 > limit) {
      return Uni.createFrom().failure(new org.pipelineframework.orchestrator.ControlPlaneAdmissionException(
          org.pipelineframework.orchestrator.ControlPlaneAdmissionDecision.deny(
              org.pipelineframework.orchestrator.ControlPlaneRejectionCode.EXECUTION_MAX_STEPS_EXCEEDED,
              "Execution '" + parent.executionId() + "' exceeded maxStepsPerExecution " + limit)));
    }
    return Uni.createFrom().item(Optional.empty());
  }

  private static org.pipelineframework.orchestrator.StepUsageStatus itemFailureStatus(Throwable failure) {
    Throwable current = failure;
    while (current != null) {
      if (current instanceof org.pipelineframework.orchestrator.TransitionPayloadTooLargeException) {
        return org.pipelineframework.orchestrator.StepUsageStatus.PAYLOAD_TOO_LARGE;
      }
      if (current instanceof org.pipelineframework.orchestrator.ControlPlaneAdmissionException admission) {
        String code = admission.decision().errorCode();
        if (org.pipelineframework.orchestrator.ControlPlaneRejectionCode.THROTTLED_BUDGET_EXCEEDED.equals(code)) {
          return org.pipelineframework.orchestrator.StepUsageStatus.THROTTLED_BUDGET_EXCEEDED;
        }
        if (org.pipelineframework.orchestrator.ControlPlaneRejectionCode.isNonRetryablePerimeterRejection(code)) {
          return org.pipelineframework.orchestrator.StepUsageStatus.RUNAWAY_BOUND_EXCEEDED;
        }
      }
      current = current.getCause();
    }
    return org.pipelineframework.orchestrator.StepUsageStatus.FAILED;
  }

  private Uni<Void> recordItemStepUsage(
      ExecutionRecord<Object, Object> parent,
      AwaitInteractionRecord record,
      AwaitUnitRecord unit,
      AwaitItemContinuationCommand command,
      long startNanos,
      org.pipelineframework.orchestrator.StepUsageStatus status,
      long requestPayloadBytes,
      long responsePayloadBytes) {
    if (stepUsageRecorder == null) {
      return Uni.createFrom().voidItem();
    }
    long wallMs = org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder.elapsedWallMs(
        startNanos, System.nanoTime(), Optional.empty());
    String transitionKey = "await-item-continuation:" + unit.unitId() + ":" + record.itemIndex();
    var input = new org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder.StepObservationInput(
        parent.tenantId(),
        parent.pipelineId(),
        parent.contractVersion(),
        parent.releaseVersion(),
        parent.executionId(),
        Math.max(0, record.stepIndex() + 1),
        Optional.empty(),
        Math.max(0, command.attempt()),
        transitionKey,
        "await-item-continuation",
        1,
        wallMs,
        java.util.OptionalInt.empty(),
        requestPayloadBytes,
        responsePayloadBytes,
        status,
        0L,
        System.currentTimeMillis());
    return stepUsageRecorder.recordStep(input)
        .replaceWithVoid()
        .onFailure().recoverWithUni(ignored -> Uni.createFrom().voidItem());
  }

  private Uni<AwaitItemContinuationResult> reconcileParentRelease(
      AwaitItemContinuationCommand command,
      AwaitInteractionRecord record,
      AwaitUnitRecord unit,
      AwaitItemContinuationHandler itemContinuationHandler) {
    return executionStateStore.getExecution(record.tenantId(), record.executionId())
        .chain(parent -> parent
            .map(current -> itemContinuationHandler.releaseAwaitParentIfReady(
                current, unit, record.stepIndex() + 1, command.nowEpochMs()))
            .orElseGet(() -> Uni.createFrom().voidItem()))
        .replaceWith(AwaitItemContinuationResult.alreadyCompleted(command));
  }

  private static AwaitItemContinuationCommand command(
      AwaitInteractionRecord record,
      int attempt,
      long nowEpochMs) {
    return new AwaitItemContinuationCommand(
        record.tenantId(),
        record.executionId(),
        record.unitId(),
        record.interactionId(),
        record.itemIndex(),
        attempt,
        nowEpochMs);
  }

  private static Optional<AwaitInteractionRecord> matchingInteraction(
      AwaitItemContinuationCommand command,
      List<AwaitInteractionRecord> records) {
    return records.stream()
        .filter(record -> command.executionId().equals(record.executionId()))
        .filter(record -> command.interactionId().equals(record.interactionId()))
        .filter(record -> record.itemIndex() != null && command.itemIndex() == record.itemIndex())
        .filter(record -> record.status() == AwaitInteractionStatus.COMPLETED)
        .findFirst();
  }

  private Uni<Void> captureOutput(
      AwaitContinuationPlan.RecordItemOutput plan,
      long nowEpochMs) {
    return executionStateStore.getExecutionByKey(plan.interaction().tenantId(), plan.key().childExecutionKey())
        .onItem().transformToUni(existing -> {
          if (existing.isPresent() && existing.get().status() == ExecutionStatus.SUCCEEDED) {
            return recordItemContinuationAndRelease(plan, nowEpochMs);
          }
          long ttl = plan.parent().ttlEpochS();
          ExecutionCreateCommand create = new ExecutionCreateCommand(
              plan.interaction().tenantId(),
              plan.key().childExecutionKey(),
              plan.parent().pipelineId(),
              plan.parent().contractVersion(),
              plan.parent().releaseVersion(),
              plan.continuationInput(),
              ExecutionResultShape.MATERIALIZED_MULTI,
              Optional.of(plan.interaction().outputType()),
              plan.parent().currentStepIndex() + 1,
              Optional.empty(),
              nowEpochMs,
              ttl,
              plan.parent().dispatchPin());
          return executionStateStore.createOrGetExecution(create)
              .onItem().transformToUni(created -> handleCreatedChild(plan, created, nowEpochMs));
        });
  }

  private Uni<Void> handleCreatedChild(
      AwaitContinuationPlan.RecordItemOutput plan,
      CreateExecutionResult created,
      long nowEpochMs) {
    ExecutionRecord<Object, Object> child = created.record();
    if (created.duplicate() && child.status() == ExecutionStatus.SUCCEEDED) {
      return recordItemContinuationAndRelease(plan, nowEpochMs);
    }
    String transitionKey = "await-item-continuation:" + plan.unit().unitId() + ":" + plan.interaction().itemIndex();
    return executionStateStore.markSucceeded(
            child.tenantId(),
            child.executionId(),
            child.version(),
            transitionKey,
            plan.segmentOutputs(),
            nowEpochMs)
        .onItem().transformToUni(updated -> handleChildSuccessUpdate(plan, updated, child, nowEpochMs));
  }

  private Uni<Void> handleChildSuccessUpdate(
      AwaitContinuationPlan.RecordItemOutput plan,
      Optional<ExecutionRecord<Object, Object>> updated,
      ExecutionRecord<Object, Object> child,
      long nowEpochMs) {
    if (updated.isPresent()) {
      return recordItemContinuationAndRelease(plan, nowEpochMs);
    }
    return executionStateStore.getExecutionByKey(plan.parent().tenantId(), child.executionKey())
        .onItem().transformToUni(current -> {
          if (current.isPresent() && current.get().status() == ExecutionStatus.SUCCEEDED) {
            return recordItemContinuationAndRelease(plan, nowEpochMs);
          }
          if (current.isPresent() && isPendingChildMaterialization(current.get())) {
            ExecutionRecord<Object, Object> refreshed = current.get();
            return executionStateStore.markSucceeded(
                    refreshed.tenantId(),
                    refreshed.executionId(),
                    refreshed.version(),
                    "await-item-continuation:" + plan.unit().unitId() + ":" + plan.interaction().itemIndex(),
                    plan.segmentOutputs(),
                    nowEpochMs)
                .onItem().transformToUni(retried -> retried.isPresent()
                    ? recordItemContinuationAndRelease(plan, nowEpochMs)
                    : executionStateStore.getExecutionByKey(plan.parent().tenantId(), child.executionKey())
                        .onItem().transformToUni(latest -> {
                          if (latest.isPresent() && latest.get().status() == ExecutionStatus.SUCCEEDED) {
                            return recordItemContinuationAndRelease(plan, nowEpochMs);
                          }
                          return childSuccessNotAdmitted(child.executionKey());
                        }));
          }
          return childSuccessNotAdmitted(child.executionKey());
        });
  }

  private static Uni<Void> childSuccessNotAdmitted(String childExecutionKey) {
    return Uni.createFrom().failure(new IllegalStateException(
        "Await item continuation child success was not admitted and child is not already SUCCEEDED: "
            + childExecutionKey));
  }

  private static boolean isPendingChildMaterialization(ExecutionRecord<Object, Object> child) {
    return child.status() == ExecutionStatus.QUEUED || child.status() == ExecutionStatus.RUNNING;
  }

  private Uni<Void> recordItemContinuationSegment(
      AwaitContinuationPlan.RecordItemOutput plan,
      long nowEpochMs) {
    return segmentBoundaryLedger.get().recordContinuationSegmentCreated(
        plan.parent(),
        plan.unit(),
        plan.key().segmentId(),
        plan.interaction().stepIndex() + 1,
        plan.aggregateStepIndex(),
        plan.continuationInput(),
        nowEpochMs);
  }

  private Uni<Void> recordItemContinuationAndRelease(
      AwaitContinuationPlan.RecordItemOutput plan,
      long nowEpochMs) {
    Integer itemIndex = plan.interaction().itemIndex();
    if (itemIndex == null) {
      return Uni.createFrom().failure(new IllegalStateException(
          "Itemized await continuation requires an item index for unit " + plan.unit().unitId()));
    }
    return recordItemContinuationSegment(plan, nowEpochMs)
        .chain(() -> awaitCoordinator.recordItemContinuationCompleted(
            plan.parent().tenantId(),
            plan.unit().unitId(),
            itemIndex,
            nowEpochMs))
        .onItem().transformToUni(currentUnit -> releaseParentIfReady(
            plan.parent(), currentUnit, plan.aggregateStepIndex(), nowEpochMs));
  }

  private Uni<Void> releaseParent(
      ItemizedParentRelease release,
      long nowEpochMs) {
    return executionStateStore.markAwaitItemContinuationsCompleted(
            release.parent().tenantId(),
            release.parent().executionId(),
            release.unit().unitId(),
            release.aggregateStepIndex(),
            release.resumePayload(),
            nowEpochMs)
        .onItem().transformToUni(updated -> updated
            .map(released -> recordReleaseAndEnqueue(released, release, nowEpochMs))
            .orElseGet(() -> enqueueAlreadyReleasedParent(release, nowEpochMs)));
  }

  private Uni<Void> enqueueAlreadyReleasedParent(
      ItemizedParentRelease release,
      long nowEpochMs) {
    return executionStateStore.getExecution(release.parent().tenantId(), release.parent().executionId())
        .onItem().transformToUni(current -> {
          if (current.isEmpty() || !releasedForStep(current.get(), release.aggregateStepIndex())) {
            return Uni.createFrom().voidItem();
          }
          return recordReleaseAndEnqueue(current.get(), release, nowEpochMs);
        });
  }

  private Uni<Void> recordReleaseAndEnqueue(
      ExecutionRecord<Object, Object> released,
      ItemizedParentRelease release,
      long nowEpochMs) {
    return segmentBoundaryLedger.get().recordContinuationSegmentCreated(
            released,
            release.unit(),
            SegmentBoundaryLedger.segmentId(released),
            release.aggregateStepIndex(),
            -1,
            release.resumePayload(),
            nowEpochMs)
        .chain(() -> workDispatcher.enqueueNow(new ExecutionWorkItem(
            released.tenantId(),
            released.executionId())))
        .invoke(() -> {
          claims.clearDispatches(release.unit());
          lifecycleRecorder.accept(new AwaitReplayLifecycleEvent(
              AwaitReplayLifecycleEvent.RESUME_RELEASED,
              released.executionId(),
              release.unit().unitId(),
              release.unit().stepId(),
              release.unit().stepIndex(),
              released.status().name(),
              null,
              null,
              null,
              null,
              release.unit().expectedItemCount(),
              release.unit().completedItemCount(),
              release.unit().dispatchComplete()));
          telemetry().recordResumeReleased(release.unit());
        })
        .replaceWithVoid();
  }

  private Uni<Void> failParentAfterContinuationError(
      AwaitContinuationPlan.FailParent plan,
      long nowEpochMs) {
    AwaitInteractionRecord record = plan.interaction();
    return executionStateStore.getExecution(record.tenantId(), record.executionId())
        .onItem().transformToUni(parent -> {
          if (parent.isEmpty() || parent.get().status().terminal()) {
            return Uni.createFrom().item(Optional.<ExecutionRecord<Object, Object>>empty());
          }
          ExecutionRecord<Object, Object> parentRecord = parent.get();
          String errorCode = "AWAIT_ITEM_CONTINUATION_FAILED";
          if (plan.failure() instanceof org.pipelineframework.orchestrator.ControlPlaneAdmissionException denied
              && denied.decision() != null && denied.decision().errorCode() != null) {
            errorCode = denied.decision().errorCode();
          } else if (plan.failure() instanceof org.pipelineframework.orchestrator.TransitionPayloadTooLargeException tooLarge) {
            errorCode = tooLarge.errorCode();
          }
          return executionStateStore.markTerminalFailure(
              parentRecord.tenantId(),
              parentRecord.executionId(),
              parentRecord.version(),
              ExecutionStatus.FAILED,
              "await-item-continuation-failed:" + record.unitId() + ":" + record.itemIndex(),
              errorCode,
              "Await item continuation failed after " + plan.attempt() + " attempts: " + plan.failure().getMessage(),
              nowEpochMs);
        })
        .replaceWithVoid();
  }

  private AwaitTelemetry telemetry() {
    AwaitTelemetry telemetry = awaitCoordinator == null ? null : awaitCoordinator.awaitTelemetry();
    return telemetry == null ? AwaitTelemetry.disabled() : telemetry;
  }

  private static long retryDelayMs(int attempt) {
    int boundedAttempt = Math.max(1, Math.min(attempt, MAX_ATTEMPTS));
    return RETRY_BASE_MS << (boundedAttempt - 1);
  }

  private static boolean releasedForStep(
      ExecutionRecord<Object, Object> record,
      int stepIndex) {
    return record != null
        && record.status() == ExecutionStatus.QUEUED
        && record.currentStepIndex() == stepIndex;
  }
}
