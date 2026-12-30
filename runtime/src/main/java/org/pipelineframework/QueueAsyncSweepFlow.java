package org.pipelineframework;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import org.pipelineframework.orchestrator.CoordinatorSweepResult;
import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionStateStore;
import org.pipelineframework.orchestrator.ExecutionStatus;
import org.pipelineframework.orchestrator.ExecutionWorkItem;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.WorkDispatcher;

class QueueAsyncSweepFlow {
  private static final int MAX_EXCLUSION_ROUNDS = 3;

  private final PipelineOrchestratorConfig orchestratorConfig;
  private final ExecutionStateStore executionStateStore;
  private final WorkDispatcher workDispatcher;
  private final AwaitTimeoutFlow awaitTimeoutFlow;
  private final QueueAsyncMaintenanceHoldFlow maintenanceHoldFlow;

  QueueAsyncSweepFlow(
      PipelineOrchestratorConfig orchestratorConfig,
      ExecutionStateStore executionStateStore,
      WorkDispatcher workDispatcher,
      AwaitTimeoutFlow awaitTimeoutFlow) {
    this(orchestratorConfig, executionStateStore, workDispatcher, awaitTimeoutFlow, null);
  }

  QueueAsyncSweepFlow(
      PipelineOrchestratorConfig orchestratorConfig,
      ExecutionStateStore executionStateStore,
      WorkDispatcher workDispatcher,
      AwaitTimeoutFlow awaitTimeoutFlow,
      QueueAsyncMaintenanceHoldFlow maintenanceHoldFlow) {
    this.orchestratorConfig = Objects.requireNonNull(orchestratorConfig, "orchestratorConfig must not be null");
    this.executionStateStore = Objects.requireNonNull(executionStateStore, "executionStateStore must not be null");
    this.workDispatcher = Objects.requireNonNull(workDispatcher, "workDispatcher must not be null");
    this.awaitTimeoutFlow = Objects.requireNonNull(awaitTimeoutFlow, "awaitTimeoutFlow must not be null");
    this.maintenanceHoldFlow = maintenanceHoldFlow;
  }

  Uni<CoordinatorSweepResult> sweepOnce(long nowEpochMs) {
    if (nowEpochMs < 0) {
      return Uni.createFrom().failure(new IllegalArgumentException("nowEpochMs must not be negative"));
    }
    int limit = orchestratorConfig.sweepLimit();
    if (limit <= 0) {
      return Uni.createFrom().failure(new IllegalArgumentException("sweep limit must be positive"));
    }
    return awaitTimeoutFlow.sweepTimedOut(nowEpochMs, limit)
        .chain(timedOutAwaitCount -> selectEligibleDueExecutions(
                nowEpochMs, limit, new LinkedHashSet<>(), new HashMap<>(), new LinkedHashMap<>(), 0)
            .onItem().transform(DueExecutionDispatchPlan::from)
            .onItem().transformToUni(plan -> dispatchDueExecutions(plan)
                .onItem().transform(dispatchedExecutionCount -> new CoordinatorSweepResult(
                    nowEpochMs,
                    limit,
                    timedOutAwaitCount,
                    dispatchedExecutionCount))));
  }

  private record ExecutionKey(String tenantId, String executionId) {
  }

  private Uni<List<ExecutionRecord<Object, Object>>> selectEligibleDueExecutions(
      long nowEpochMs,
      int limit,
      Set<String> excludedHeldCircuits,
      Map<String, Boolean> holdCache,
      Map<ExecutionKey, ExecutionRecord<Object, Object>> collectedByKey,
      int round) {
    Uni<List<ExecutionRecord<Object, Object>>> query = excludedHeldCircuits.isEmpty()
        ? executionStateStore.findDueExecutions(nowEpochMs, limit)
        : Uni.createFrom().deferred(() ->
                executionStateStore.findDueExecutionsExcludingCircuits(
                    nowEpochMs, limit, Set.copyOf(excludedHeldCircuits)))
            .onFailure(UnsupportedOperationException.class)
            .recoverWithItem(ignored -> List.of());
    return query.chain(dueExecutions -> {
      if (maintenanceHoldFlow == null || !maintenanceHoldFlow.isSharedStoreConfigured() || dueExecutions.isEmpty()) {
        for (ExecutionRecord<Object, Object> record : dueExecutions) {
          if (collectedByKey.size() >= limit) {
            break;
          }
          collectedByKey.putIfAbsent(new ExecutionKey(record.tenantId(), record.executionId()), record);
        }
        return Uni.createFrom().item(List.copyOf(collectedByKey.values()));
      }
      Set<String> uncheckedIdentities = dueExecutions.stream()
          .filter(record -> record.status() == ExecutionStatus.WAIT_RETRY
              && record.circuitIdentity() != null
              && !record.circuitIdentity().isBlank()
              && !holdCache.containsKey(record.circuitIdentity()))
          .map(ExecutionRecord::circuitIdentity)
          .collect(Collectors.toSet());
      Uni<Void> resolveHolds = uncheckedIdentities.isEmpty()
          ? Uni.createFrom().voidItem()
          : Multi.createFrom().iterable(uncheckedIdentities)
              .onItem().transformToUniAndConcatenate(identity ->
                  maintenanceHoldFlow.isActivelyHeldForSweep(identity)
                      .invoke(held -> holdCache.put(identity, held)))
              .collect().asList()
              .replaceWithVoid();
      return resolveHolds.chain(() -> {
        int newlyExcluded = 0;
        for (ExecutionRecord<Object, Object> record : dueExecutions) {
          if (record.status() == ExecutionStatus.WAIT_RETRY
              && record.circuitIdentity() != null
              && Boolean.TRUE.equals(holdCache.get(record.circuitIdentity()))) {
            if (excludedHeldCircuits.add(record.circuitIdentity())) {
              newlyExcluded++;
            }
            continue;
          }
          if (collectedByKey.size() < limit) {
            collectedByKey.putIfAbsent(new ExecutionKey(record.tenantId(), record.executionId()), record);
          }
        }
        if (newlyExcluded > 0
            && collectedByKey.size() < limit
            && dueExecutions.size() >= limit
            && round + 1 < MAX_EXCLUSION_ROUNDS) {
          return selectEligibleDueExecutions(
              nowEpochMs, limit, excludedHeldCircuits, holdCache, collectedByKey, round + 1);
        }
        return Uni.createFrom().item(new ArrayList<>(collectedByKey.values()));
      });
    });
  }

  private Uni<Integer> dispatchDueExecutions(DueExecutionDispatchPlan plan) {
    if (plan.empty()) {
      return Uni.createFrom().item(0);
    }
    return Multi.createFrom().iterable(plan.workItems())
        .onItem().transformToUniAndConcatenate(this::enqueueDueExecution)
        .collect().asList()
        .onItem().transformToUni(this::failIfAnyDispatchFailed)
        .replaceWith(plan.workItems().size());
  }

  private Uni<Optional<Throwable>> enqueueDueExecution(ExecutionWorkItem item) {
    return workDispatcher.enqueueNow(item)
        .replaceWith(Optional.<Throwable>empty())
        .onFailure().recoverWithItem(failure -> Optional.of(new IllegalStateException(
            "Failed to re-dispatch due execution " + item.executionId(),
            failure)));
  }

  private Uni<Void> failIfAnyDispatchFailed(List<Optional<Throwable>> results) {
    List<Throwable> failures = results.stream()
        .flatMap(Optional::stream)
        .toList();
    if (failures.isEmpty()) {
      return Uni.createFrom().voidItem();
    }
    if (failures.size() == 1) {
      return Uni.createFrom().failure(failures.get(0));
    }
    IllegalStateException combined = new IllegalStateException(
        "Failed to re-dispatch " + failures.size() + " due executions",
        failures.get(0));
    failures.stream().skip(1).forEach(combined::addSuppressed);
    return Uni.createFrom().failure(combined);
  }
}
