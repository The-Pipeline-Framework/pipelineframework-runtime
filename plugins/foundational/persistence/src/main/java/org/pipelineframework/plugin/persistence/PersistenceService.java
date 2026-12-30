/*
 * Copyright (c) 2023-2025 Mariano Barcia
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.pipelineframework.plugin.persistence;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle;
import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.Cancellable;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;
import org.pipelineframework.blocking.BlockingExecutions;
import org.pipelineframework.config.PipelineConfig;
import org.pipelineframework.config.StepConfig;
import org.pipelineframework.parallelism.OrderingRequirement;
import org.pipelineframework.parallelism.ParallelismHints;
import org.pipelineframework.parallelism.ThreadSafety;
import org.pipelineframework.persistence.PersistenceFailureKind;
import org.pipelineframework.service.ReactiveStreamSideEffectService;
import org.pipelineframework.step.Configurable;
import org.pipelineframework.step.NonRetryableException;
import org.pipelineframework.step.StreamStepConfigHolder;
import org.pipelineframework.telemetry.PipelineRetryTelemetry;

/**
 * A general-purpose persistence plugin that can persist any entity that has a corresponding
 * PersistenceProvider configured in the system.
 */
public class PersistenceService<T> implements ReactiveStreamSideEffectService<T>, ParallelismHints {
    private static final Set<String> TRANSIENT_SQL_STATES = Set.of(
        "25006", // read_only_sql_transaction (failover / demoted replica)
        "40001", // serialization_failure
        "40P01", // deadlock_detected
        "53300", // too_many_connections
        "53400", // configuration_limit_exceeded
        "57P01", // admin_shutdown
        "57P02", // crash_shutdown
        "57P03"  // cannot_connect_now
    );

    private static final Configurable DEFAULT_RETRY_CLASSIFIER = new Configurable() {
        @Override
        public StepConfig effectiveConfig() {
            return new StepConfig();
        }

        @Override
        public void initialiseWithConfig(StepConfig config) {
            // Static default classifier only.
        }
    };

    private record StreamRetryPolicy(
        Class<?> telemetryStepClass,
        StepConfig stepConfig,
        Predicate<Throwable> retryPredicate
    ) {
        boolean isEnabled() {
            return stepConfig != null && stepConfig.retryLimit() > 0;
        }
    }

    private final Logger logger = Logger.getLogger(PersistenceService.class);

    @Inject
    @ConfigProperty(name = "pipeline.host.read-only", defaultValue = "false")
    boolean readOnlyHost;

    @Inject
    PersistenceManager persistenceManager;

    @Inject
    PersistenceConfig config;

    @Inject
    Vertx vertx;

    @Inject
    Instance<PipelineConfig> pipelineConfig;

    /**
     * Persists the given item using the configured PersistenceProvider and emits the original item.
     * <p>
     * The method applies duplicate-key handling according to configuration (IGNORE emits the original
     * item, UPSERT attempts an upsert via the provider, FAIL propagates the original failure). Non-transient
     * persistence errors are wrapped as a NonRetryableException; transient errors are propagated as-is.
     * Depending on configuration and current Vert.x context, persistence may be executed on a duplicated
     * Vert.x context or directly via the provider.
     *
     * @param item the entity to persist; if null, the method returns a null item
     * @return the same `item` instance that was passed in (or `null` if `item` was null)
     */
    @Override
    public Uni<T> process(T item) {
        if (readOnlyHost) {
            return Uni.createFrom().failure(
                new IllegalStateException("Write persistence is disabled when pipeline.host.read-only=true"));
        }
        logger.debugf("PersistenceService.process() called with item: %s (class: %s)",
            item != null ? item.toString() : "null",
            item != null ? item.getClass().getName() : "null");
        if (item == null) {
            logger.debug("Received null item to persist, returning null");
            return Uni.createFrom().nullItem();
        }

        return persistRepresentation(toPersistenceRepresentation(item)).replaceWith(item);
    }

    /**
     * Translates a canonical domain item into its external persistence representation prior to storage.
     *
     * <p>Generated v3 persistence side-effect beans override this hook to apply their configured
     * persistence {@code Mapper} identically for both single-item and batched stream persistence.</p>
     *
     * @param item non-null domain item
     * @return the persistence representation passed to {@link PersistenceManager}
     */
    protected Object toPersistenceRepresentation(T item) {
        return item;
    }

    /**
     * Declares whether intra-execution demand-driven stream batching is active for the currently
     * configured provider and settings.
     *
     * @return {@code true} when batching is enabled, {@code batch.max-size > 1}, and the active
     *         provider supports native batch persistence
     */
    @Override
    public boolean supportsStreamExecution() {
        if (config == null || !config.batchEnabled()) {
            return false;
        }
        if (config.batchMaxSize() < 1) {
            throw new IllegalStateException(
                "Invalid persistence.batch.max-size=" + config.batchMaxSize()
                    + ". Value must be >= 1 (set to 1 to disable coalescing).");
        }
        return config.batchMaxSize() > 1
            && persistenceManager != null
            && persistenceManager.supportsBatch();
    }

    /**
     * Persists a stream of items within a single pipeline execution. When {@link #supportsStreamExecution()}
     * is {@code true}, uses demand-driven ("coalesce-while-busy") batching so items commit in single
     * transactions without stalling sparse streams or over-prefetching past downstream backpressure.
     *
     * @param input the intra-execution stream of items to persist
     * @return the stream emitting the original items unchanged after persistence commit
     */
    @Override
    public Multi<T> process(Multi<T> input) {
        if (readOnlyHost) {
            return Multi.createFrom().failure(
                new IllegalStateException("Write persistence is disabled when pipeline.host.read-only=true"));
        }
        if (input == null) {
            return Multi.createFrom().failure(new IllegalArgumentException("input stream must not be null"));
        }
        if (!supportsStreamExecution()) {
            return input.onItem().transformToUni(this::process).concatenate();
        }
        Optional<StreamRetryPolicy> retryPolicy = resolveStreamRetryPolicy();
        return DemandDrivenBatchOperator.applyWithOutcome(
            input,
            config.batchMaxSize(),
            items -> persistItemBatch(items, retryPolicy));
    }

    private Optional<StreamRetryPolicy> resolveStreamRetryPolicy() {
        Optional<Configurable> activeStep = StreamStepConfigHolder.current();
        if (activeStep.isPresent()) {
            Configurable step = activeStep.get();
            StepConfig effective = step.effectiveConfig();
            if (effective != null) {
                return Optional.of(new StreamRetryPolicy(step.getClass(), effective, step::shouldRetry));
            }
        }
        if (pipelineConfig != null && pipelineConfig.isResolvable()) {
            StepConfig defaults = pipelineConfig.get().defaults();
            if (defaults != null) {
                return Optional.of(
                    new StreamRetryPolicy(this.getClass(), defaults, DEFAULT_RETRY_CLASSIFIER::shouldRetry));
            }
        }
        return Optional.empty();
    }

    private Uni<DemandDrivenBatchOperator.BatchOutcome<T>> persistItemBatch(
        List<T> items,
        Optional<StreamRetryPolicy> retryPolicy
    ) {
        if (items.isEmpty()) {
            return Uni.createFrom().item(DemandDrivenBatchOperator.BatchOutcome.success(List.of()));
        }
        if (items.size() == 1) {
            T single = items.getFirst();
            return withStreamRetry(() -> process(single), retryPolicy, false)
                .onItem().transform(
                    persisted -> DemandDrivenBatchOperator.BatchOutcome.success(List.of(persisted)));
        }
        if (persistenceManager == null) {
            return Uni.createFrom().failure(new IllegalStateException("PersistenceManager is not available"));
        }
        List<Object> representations = new ArrayList<>(items.size());
        for (T item : items) {
            representations.add(toPersistenceRepresentation(item));
        }
        List<Object> immutableReps = List.copyOf(representations);
        try {
            shouldUseVertxContext();
        } catch (IllegalStateException failure) {
            return Uni.createFrom().failure(failure);
        }
        // Only issue a multi-entity batch write when a single batch-capable provider supports all
        // entities in the chunk; heterogeneous batches execute sequentially without risking replay
        // of already-committed leading items.
        if (!persistenceManager.supportsBatchForAll(immutableReps)) {
            return persistItemsIndividually(items, List.of(), retryPolicy);
        }
        PersistenceDuplicateKeyPolicy duplicateKeyPolicy =
            PersistenceDuplicateKeyPolicy.fromConfig(config != null ? config.duplicateKey() : null);
        Supplier<Uni<List<Object>>> batchOp = selectBatchOperation(immutableReps, duplicateKeyPolicy);
        Object sampleRep = immutableReps.getFirst();
        Uni<List<Object>> batchWrite = withStreamRetry(
            () -> executeWithProviderContext(sampleRep, batchOp),
            retryPolicy,
            true,
            sampleRep);
        return batchWrite
            .onItem().transform(ignored -> DemandDrivenBatchOperator.BatchOutcome.success(items))
            .onFailure().recoverWithUni(failure -> handleBatchFailure(items, immutableReps, failure, retryPolicy));
    }

    private Supplier<Uni<List<Object>>> selectBatchOperation(
        List<Object> immutableReps,
        PersistenceDuplicateKeyPolicy policy
    ) {
        if (policy == PersistenceDuplicateKeyPolicy.IGNORE && persistenceManager.supportsNativeIgnore()) {
            return () -> persistenceManager.persistBatchIgnore(immutableReps);
        }
        if (policy == PersistenceDuplicateKeyPolicy.UPSERT && persistenceManager.supportsNativeUpsert()) {
            return () -> persistenceManager.persistOrUpdateBatch(immutableReps);
        }
        return () -> persistenceManager.persistBatch(immutableReps);
    }

    private Uni<DemandDrivenBatchOperator.BatchOutcome<T>> handleBatchFailure(
        List<T> items,
        List<Object> representations,
        Throwable failure,
        Optional<StreamRetryPolicy> retryPolicy
    ) {
        Object sampleRep = representations != null && !representations.isEmpty() ? representations.getFirst() : null;
        if (failure instanceof PartialBatchPersistenceException partial) {
            int committedCount = Math.min(partial.committedEntities().size(), items.size());
            List<T> alreadyCommitted = items.subList(0, committedCount);
            Throwable cause = partial.getCause() != null ? partial.getCause() : partial;
            if (isTransientDbError(sampleRep, cause)) {
                logger.error("Transient database error while persisting partial batch", cause);
                return Uni.createFrom().item(
                    DemandDrivenBatchOperator.BatchOutcome.partialFailure(alreadyCommitted, cause));
            }
            List<T> remaining = items.subList(committedCount, items.size());
            return persistItemsIndividually(remaining, alreadyCommitted, retryPolicy);
        }
        if (isTransientDbError(sampleRep, failure)) {
            logger.error("Transient database error while persisting batch", failure);
            return Uni.createFrom().failure(failure);
        }
        // Dialects with primary-key-targeted upsert (PostgreSQL, H2) already ran persistOrUpdateBatch
        // on the first round-trip. Dialects without PK-only upsert (MySQL) must NOT retry the entire
        // batch through ON DUPLICATE KEY UPDATE, which can overwrite rows on secondary UNIQUE conflicts;
        // instead fall back per item so only verified primary-key conflicts upsert while secondary
        // unique violations fail cleanly without touching existing rows.
        logger.debugf("Persistence batch of %d items failed non-transiently; falling back to per-item persistence",
            items.size());
        return persistItemsIndividually(items, List.of(), retryPolicy);
    }

    private Uni<DemandDrivenBatchOperator.BatchOutcome<T>> persistItemsIndividually(
        List<T> items,
        List<T> alreadyCommitted,
        Optional<StreamRetryPolicy> retryPolicy
    ) {
        return Uni.createFrom().deferred(() -> {
            List<T> committed = new ArrayList<>(alreadyCommitted.size() + items.size());
            committed.addAll(alreadyCommitted);
            return persistItemAt(items, 0, committed, retryPolicy);
        });
    }

    private Uni<DemandDrivenBatchOperator.BatchOutcome<T>> persistItemAt(
        List<T> items,
        int index,
        List<T> committed,
        Optional<StreamRetryPolicy> retryPolicy
    ) {
        if (index >= items.size()) {
            return Uni.createFrom().item(DemandDrivenBatchOperator.BatchOutcome.success(committed));
        }
        T current = items.get(index);
        return withStreamRetry(() -> process(current), retryPolicy, false)
            .onItemOrFailure().transformToUni((persisted, failure) -> {
                if (failure != null) {
                    return Uni.createFrom().item(
                        DemandDrivenBatchOperator.BatchOutcome.partialFailure(committed, failure));
                }
                committed.add(persisted);
                return persistItemAt(items, index + 1, committed, retryPolicy);
            });
    }

    private <R> Uni<R> withStreamRetry(
        Supplier<Uni<R>> operationSupplier,
        Optional<StreamRetryPolicy> retryPolicy,
        boolean transientBatchOnly
    ) {
        return withStreamRetry(operationSupplier, retryPolicy, transientBatchOnly, null);
    }

    private <R> Uni<R> withStreamRetry(
        Supplier<Uni<R>> operationSupplier,
        Optional<StreamRetryPolicy> retryPolicy,
        boolean transientBatchOnly,
        Object sampleRepresentation
    ) {
        Uni<R> deferred = Uni.createFrom().deferred(() -> {
            Uni<R> result = operationSupplier.get();
            if (result == null) {
                return Uni.createFrom().failure(new NullPointerException("Persistence operation returned null Uni"));
            }
            return result;
        });
        if (retryPolicy.isEmpty() || !retryPolicy.get().isEnabled()) {
            return deferred;
        }
        StreamRetryPolicy policy = retryPolicy.get();
        Predicate<Throwable> predicate = failure -> {
            if (failure == null || failure instanceof PartialBatchPersistenceException) {
                return false;
            }
            if (transientBatchOnly && !isTransientDbError(sampleRepresentation, failure)) {
                return false;
            }
            return policy.retryPredicate().test(failure);
        };
        StepConfig stepConfig = policy.stepConfig();
        return deferred
            .onFailure(predicate)
            .invoke(t -> PipelineRetryTelemetry.recordRetry(policy.telemetryStepClass(), t))
            .onFailure(predicate)
            .retry()
            .withBackOff(stepConfig.retryWait(), stepConfig.maxBackoff())
            .withJitter(stepConfig.jitter() ? 0.5 : 0.0)
            .atMost(stepConfig.retryLimit());
    }

    private <R> Uni<R> executeWithProviderContext(Object sampleRepresentation, Supplier<Uni<R>> operationSupplier) {
        return Uni.createFrom().deferred(() -> {
            boolean useVertx = shouldUseVertxContext(sampleRepresentation);
            boolean providerSafe = persistenceManager.threadSafety() == ThreadSafety.SAFE;
            if (!useVertx) {
                return runOnBlockingContext(operationSupplier);
            }
            if (providerSafe) {
                return runDirectlyWithTimeout(operationSupplier);
            }
            return runOnVertxContext(operationSupplier);
        });
    }

    /**
     * Persists an external representation using the standard persistence policy.
     *
     * <p>This protected seam lets a generated component boundary translate a canonical domain
     * value before persistence while retaining all existing provider, duplicate-key, retry, and
     * Vert.x-context behavior. It deliberately does not know how a representation is mapped.</p>
     *
     * @param representation the value supplied to the persistence provider
     * @param <R> representation type
     * @return the persisted representation
     */
    protected <R> Uni<R> persistRepresentation(R representation) {
        if (readOnlyHost) {
            return Uni.createFrom().failure(
                new IllegalStateException("Write persistence is disabled when pipeline.host.read-only=true"));
        }
        java.util.Objects.requireNonNull(representation, "representation must not be null");
        logger.debugf("Using persistenceManager: %s to persist item of type: %s",
            persistenceManager != null ? persistenceManager.getClass().getName() : "null",
            representation.getClass().getName());
        if (persistenceManager == null) {
            return Uni.createFrom().failure(new IllegalStateException("PersistenceManager is not available"));
        }
        boolean usedNativeConflictHandling = false;
        boolean useVertx = false;
        boolean providerSafe = false;
        boolean applyDeadline = false;
        int timeoutSeconds = 30;
        Uni<R> persistUni;
        try {
            useVertx = shouldUseVertxContext(representation);
            providerSafe = persistenceManager.threadSafety() == ThreadSafety.SAFE;
            applyDeadline = useVertx && (providerSafe || vertx != null);
            if (applyDeadline) {
                timeoutSeconds = resolveVertxTimeoutSeconds();
            }
            PersistenceDuplicateKeyPolicy policy =
                PersistenceDuplicateKeyPolicy.fromConfig(config != null ? config.duplicateKey() : null);
            usedNativeConflictHandling =
                (policy == PersistenceDuplicateKeyPolicy.IGNORE && persistenceManager.supportsNativeIgnore())
                || (policy == PersistenceDuplicateKeyPolicy.UPSERT && persistenceManager.supportsNativeUpsert());
            Supplier<Uni<R>> singleOp = selectSingleOperation(representation, policy);
            persistUni = executeSingleAttempt(singleOp, useVertx, providerSafe);
        } catch (IllegalStateException failure) {
            persistUni = Uni.createFrom().failure(failure);
        }
        // When native PK-targeted SQL (for example PostgreSQL ON CONFLICT (<pk>) DO NOTHING/UPDATE
        // or H2 MERGE INTO ... KEY (<pk>)) already handled primary-key conflicts at the database,
        // any remaining unique violation (SQLSTATE 23505) is a secondary unique constraint violation
        // and must fail rather than be ignored or retried.
        final boolean recoveryUseVertx = useVertx;
        final boolean recoveryProviderSafe = providerSafe;
        Uni<R> recoveredUni = usedNativeConflictHandling
            ? persistUni
            : persistUni
                .onFailure(failure -> isRecoverablePrimaryKeyDuplicate(representation, failure))
                .recoverWithUni(failure -> handleDuplicateKey(representation, failure, recoveryUseVertx, recoveryProviderSafe));
        if (applyDeadline) {
            recoveredUni = recoveredUni.ifNoItem().after(Duration.ofSeconds(timeoutSeconds)).fail();
        }
        return recoveredUni
            .onItem().invoke(result -> logger.debugf("Successfully persisted entity: %s", result != null ? result.getClass().getName() : "null"))
            .onFailure().invoke(failure -> logger.error("Failed to persist entity", failure))
            .onFailure().transform(failure -> isTransientDbError(representation, failure)
                ? failure
                : new NonRetryableException("Non-transient persistence error", failure));
    }

    private <R> Supplier<Uni<R>> selectSingleOperation(R representation, PersistenceDuplicateKeyPolicy policy) {
        if (policy == PersistenceDuplicateKeyPolicy.IGNORE && persistenceManager.supportsNativeIgnore()) {
            return () -> persistenceManager.persistIgnore(representation);
        }
        if (policy == PersistenceDuplicateKeyPolicy.UPSERT && persistenceManager.supportsNativeUpsert()) {
            return () -> persistenceManager.persistOrUpdate(representation);
        }
        return () -> persistenceManager.persist(representation);
    }

    private <R> Uni<R> runOnBlockingContext(Supplier<Uni<R>> operationSupplier) {
        return BlockingExecutions.supply(this, operationSupplier)
            .chain(operation -> operation);
    }

    /**
     * Determine whether persistence operations should run reactively or be offloaded to a blocking
     * context based on the resolved {@link org.pipelineframework.persistence.PersistenceProvider}.
     *
     * @return {@code false} when the active provider declares {@code isBlocking() == true},
     *         {@code true} otherwise
     */
    private boolean shouldUseVertxContext() {
        return shouldUseVertxContext(null);
    }

    private boolean shouldUseVertxContext(Object sampleRepresentation) {
        if (persistenceManager == null) {
            return true;
        }
        persistenceManager.validateConfiguredProvider();
        return !persistenceManager.usesBlockingProvider(sampleRepresentation);
    }

    private PersistenceFailureKind classifyWithProvider(Object representation, Throwable failure) {
        if (persistenceManager == null || failure == null) {
            return PersistenceFailureKind.UNKNOWN;
        }
        PersistenceFailureKind kind = persistenceManager.classifyFailure(representation, failure);
        return kind != null ? kind : PersistenceFailureKind.UNKNOWN;
    }

    private boolean isTransientDbError(Object representation, Throwable failure) {
        PersistenceFailureKind kind = classifyWithProvider(representation, failure);
        return switch (kind) {
            case TRANSIENT -> true;
            case PRIMARY_KEY_DUPLICATE, SECONDARY_UNIQUE_VIOLATION, NON_RETRYABLE -> false;
            case UNKNOWN -> isTransientDbError(failure);
        };
    }

    private boolean isRecoverablePrimaryKeyDuplicate(Object representation, Throwable failure) {
        PersistenceFailureKind kind = classifyWithProvider(representation, failure);
        return switch (kind) {
            case PRIMARY_KEY_DUPLICATE -> true;
            case SECONDARY_UNIQUE_VIOLATION, TRANSIENT, NON_RETRYABLE -> false;
            case UNKNOWN -> isRecoverablePrimaryKeyDuplicate(failure);
        };
    }

    private <R> Uni<R> executeSingleAttempt(
        Supplier<Uni<R>> operationSupplier,
        boolean useVertx,
        boolean providerSafe
    ) {
        if (!useVertx) {
            return runOnBlockingContext(operationSupplier);
        }
        if (providerSafe) {
            Uni<R> result = operationSupplier.get();
            if (result == null) {
                return Uni.createFrom().failure(new NullPointerException("Persistence operation returned null Uni"));
            }
            return result;
        }
        return runOnVertxContextWithoutDeadline(operationSupplier);
    }

    private int resolveVertxTimeoutSeconds() {
        int timeoutSeconds = config != null ? config.vertxContextTimeoutSeconds() : 30;
        if (timeoutSeconds < 1) {
            throw new IllegalStateException(
                "Invalid persistence.vertx-context-timeout-seconds=" + timeoutSeconds
                    + ". Value must be >= 1.");
        }
        return timeoutSeconds;
    }

    private <R> Uni<R> runDirectlyWithTimeout(Supplier<Uni<R>> operationSupplier) {
        int timeoutSeconds;
        try {
            timeoutSeconds = resolveVertxTimeoutSeconds();
        } catch (IllegalStateException failure) {
            return Uni.createFrom().failure(failure);
        }
        Uni<R> result = operationSupplier.get();
        if (result == null) {
            return Uni.createFrom().failure(new NullPointerException("Persistence operation returned null Uni"));
        }
        return result.ifNoItem().after(Duration.ofSeconds(timeoutSeconds)).fail();
    }

    private <R> Uni<R> runOnVertxContext(Supplier<Uni<R>> operationSupplier) {
        if (vertx == null) {
            return operationSupplier.get();
        }
        int timeoutSeconds;
        try {
            timeoutSeconds = resolveVertxTimeoutSeconds();
        } catch (IllegalStateException failure) {
            return Uni.createFrom().failure(failure);
        }
        return runOnVertxContextWithoutDeadline(operationSupplier)
            .ifNoItem().after(Duration.ofSeconds(timeoutSeconds)).fail();
    }

    private <R> Uni<R> runOnVertxContextWithoutDeadline(Supplier<Uni<R>> operationSupplier) {
        if (vertx == null) {
            return operationSupplier.get();
        }
        Context baseContext = vertx.getOrCreateContext();
        Context context = VertxContext.createNewDuplicatedContext(baseContext);
        VertxContextSafetyToggle.setContextSafe(context, true);
        return Uni.createFrom().<R>emitter(emitter -> {
            AtomicReference<Cancellable> subscriptionRef = new AtomicReference<>();
            Object lifecycleLock = new Object();
            boolean[] terminated = { false };
            emitter.onTermination(() -> {
                synchronized (lifecycleLock) {
                    if (terminated[0]) {
                        return;
                    }
                    terminated[0] = true;
                    Cancellable subscription = subscriptionRef.getAndSet(null);
                    if (subscription != null) {
                        subscription.cancel();
                    }
                }
            });
            context.runOnContext(ignored -> {
                synchronized (lifecycleLock) {
                    if (terminated[0]) {
                        return;
                    }
                    try {
                        Cancellable subscription = operationSupplier.get()
                            .subscribe().with(emitter::complete, emitter::fail);
                        if (terminated[0]) {
                            subscription.cancel();
                        } else {
                            subscriptionRef.set(subscription);
                        }
                    } catch (Throwable t) {
                        emitter.fail(t);
                    }
                }
            });
        });
    }

    /**
     * Handle a duplicate-key persistence error according to the configured duplicate-key policy.
     *
     * @param item         the original entity that was being persisted
     * @param failure      the original failure that indicates a duplicate-key condition
     * @param useVertx     whether the provider runs on a reactive Vert.x path
     * @param providerSafe whether the provider is thread-safe without a duplicated Vert.x context
     * @return a Uni that:
     *         - emits the original `item` when the policy is IGNORE,
     *         - performs an upsert and then emits the original `item` when the policy is UPSERT,
     *         - fails with the original `failure` when the policy is FAIL
     */
    private <R> Uni<R> handleDuplicateKey(R item, Throwable failure, boolean useVertx, boolean providerSafe) {
        String policyValue = config != null ? config.duplicateKey() : null;
        PersistenceDuplicateKeyPolicy policy = PersistenceDuplicateKeyPolicy.fromConfig(policyValue);
        return switch (policy) {
            case IGNORE -> Uni.createFrom().item(item);
            case UPSERT -> executeSingleAttempt(
                () -> persistenceManager.persistOrUpdate(item), useVertx, providerSafe).replaceWith(item);
            case FAIL -> Uni.createFrom().failure(failure);
        };
    }

    /**
     * Determines whether a Throwable represents a transient database connectivity or failover issue.
     *
     * @param failure the throwable to inspect; walks primary/cause chains and suppressed exceptions cycle-safely
     * @return {@code true} if the failure graph represents a transient database error without a
     *         duplicate-key conflict or overriding primary permanent SQLSTATE, {@code false} otherwise
     */
    protected boolean isTransientDbError(Throwable failure) {
        if (failure == null) {
            return false;
        }
        ArrayDeque<Throwable> primaryPending = new ArrayDeque<>();
        ArrayDeque<Throwable> suppressedPending = new ArrayDeque<>();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        primaryPending.add(failure);

        boolean matchedDuplicate = false;
        boolean matchedPrimaryExplicitTransient = false;
        boolean matchedSuppressedExplicitTransient = false;
        boolean matchedPrimaryPermanentSqlState = false;
        boolean matchedAnyPermanentSqlState = false;
        boolean matchedTransientMessage = false;

        while (!primaryPending.isEmpty() || !suppressedPending.isEmpty()) {
            boolean onPrimaryChain = !primaryPending.isEmpty();
            Throwable current = onPrimaryChain
                ? primaryPending.removeFirst()
                : suppressedPending.removeFirst();
            if (!seen.add(current)) {
                continue;
            }
            String sqlState = extractSqlState(current);
            if (isDuplicateKeyThrowable(current, sqlState)) {
                matchedDuplicate = true;
            }
            if (isSqlStateBearingException(current) && isPermanentSqlState(sqlState)) {
                matchedAnyPermanentSqlState = true;
                if (onPrimaryChain) {
                    matchedPrimaryPermanentSqlState = true;
                }
            }
            if (isKnownTransientExceptionType(current, sqlState)) {
                if (onPrimaryChain) {
                    matchedPrimaryExplicitTransient = true;
                } else {
                    matchedSuppressedExplicitTransient = true;
                }
            } else if (hasTransientErrorMessage(current, sqlState)) {
                matchedTransientMessage = true;
            }

            Throwable cause = current.getCause();
            if (cause != null) {
                if (onPrimaryChain) {
                    primaryPending.add(cause);
                } else {
                    suppressedPending.add(cause);
                }
            }
            for (Throwable suppressed : current.getSuppressed()) {
                if (suppressed != null) {
                    suppressedPending.add(suppressed);
                }
            }
        }

        if (matchedDuplicate) {
            return false;
        }
        if (matchedPrimaryExplicitTransient) {
            return true;
        }
        if (matchedPrimaryPermanentSqlState) {
            return false;
        }
        if (matchedSuppressedExplicitTransient) {
            return true;
        }
        return matchedTransientMessage && !matchedAnyPermanentSqlState;
    }

    /**
     * Determines if the given exception is of a type or SQLSTATE that explicitly indicates a transient database error.
     *
     * @param throwable the exception to check
     * @param sqlState normalized SQLSTATE already extracted from {@code throwable}
     * @return true if the exception type or SQLSTATE is known to indicate transient database errors
     */
    private boolean isKnownTransientExceptionType(Throwable throwable, String sqlState) {
        // SQL transient exceptions, Vert.x closed connections, and Mutiny/JDK deadline timeouts
        if (throwable instanceof java.sql.SQLTransientException
            || throwable instanceof io.smallrye.mutiny.TimeoutException
            || throwable instanceof java.util.concurrent.TimeoutException
            || isHierarchyInstanceOf(throwable, "io.vertx.sqlclient.ClosedConnectionException")) {
            return true;
        }

        if (isSqlStateBearingException(throwable) && !sqlState.isEmpty()) {
            if (isTransientSqlState(sqlState)) {
                return true;
            }
            if (isPermanentSqlState(sqlState)) {
                return false;
            }
        }

        if (isPgException(throwable)) {
            String message = throwable.getMessage();
            if (message == null || message.isBlank()) {
                message = invokeStringGetter(throwable, "getErrorMessage");
            }
            if (message != null) {
                String lowerMessage = message.toLowerCase(java.util.Locale.ROOT);
                if (lowerMessage.contains("terminating connection")
                    || lowerMessage.contains("connection lost")) {
                    return true;
                }
            }
        }

        String throwableClassName = throwable.getClass().getName();
        // Hibernate Reactive specific transient exceptions (if they exist)
        // Check for common Hibernate and database driver transient exceptions
        if (throwableClassName.contains("hibernate") &&
            (throwableClassName.toLowerCase(java.util.Locale.ROOT).contains("transient")
                || throwableClassName.toLowerCase(java.util.Locale.ROOT).contains("connection")
                || throwableClassName.toLowerCase(java.util.Locale.ROOT).contains("timeout"))) {
            return true;
        }

        // MySQL-specific connection exceptions (more specific than just checking package name)
        if (throwableClassName.startsWith("com.mysql.cj.exceptions.")) {
            // Check for specific MySQL connection-related exception types
            return throwableClassName.contains("CommunicationsException") ||
                    throwableClassName.contains("ConnectionException") ||
                    throwableClassName.contains("MySQLTimeoutException") ||
                    throwableClassName.contains("SSLException");// Only return true for specific connection-related MySQL exceptions
        }

        // Oracle-specific connection exceptions
        if (throwableClassName.startsWith("oracle.jdbc")) {
            // Check for Oracle connection-related exceptions
            return throwableClassName.contains("OracleConnection") ||
                    throwableClassName.contains("SQLRecoverableException");// Only return true for connection-related Oracle exceptions
        }

        // Microsoft SQL Server exceptions
        if (throwableClassName.startsWith("com.microsoft.sqlserver.jdbc")) {
            // Check for SQL Server connection-related exceptions
            if (throwableClassName.contains("SQLServerException")) {
                // Check if the message indicates a connection issue
                String message = throwable.getMessage();
                if (message != null) {
                    String lowerMessage = message.toLowerCase(java.util.Locale.ROOT);
                    // Common connection-related messages in SQL Server exceptions
                    return lowerMessage.contains("connection timed out") ||
                            lowerMessage.contains("connection reset") ||
                            lowerMessage.contains("the connection is closed") ||
                            lowerMessage.contains("tcp provider") ||
                            lowerMessage.contains("connection was terminated");
                }
            }
            return false; // Only return true for connection-related SQL Server exceptions
        }

        return false;
    }

    private boolean hasTransientErrorMessage(Throwable throwable, String sqlState) {
        if (isSqlStateBearingException(throwable) && isPermanentSqlState(sqlState)) {
            return false;
        }
        String msg = throwable.getMessage();
        if (msg == null) {
            return false;
        }
        String lowerMsg = msg.toLowerCase(java.util.Locale.ROOT);
        return lowerMsg.contains("connection refused")
            || lowerMsg.contains("connection closed")
            || lowerMsg.contains("timeout")
            || lowerMsg.contains("connection reset")
            || lowerMsg.contains("communications link failure");
    }

    private boolean isSqlStateBearingException(Throwable throwable) {
        return throwable instanceof java.sql.SQLException
            || isHierarchyInstanceOf(throwable, "io.vertx.sqlclient.DatabaseException")
            || isPgException(throwable);
    }

    private boolean isPgException(Throwable throwable) {
        return isHierarchyInstanceOf(throwable, "io.vertx.pgclient.PgException")
            || isHierarchyInstanceOf(throwable, "org.postgresql.util.PSQLException");
    }

    private static boolean isHierarchyInstanceOf(Throwable throwable, String targetClassName) {
        for (Class<?> current = throwable.getClass(); current != null; current = current.getSuperclass()) {
            if (targetClassName.equals(current.getName())) {
                return true;
            }
        }
        return false;
    }

    private String extractSqlState(Throwable throwable) {
        if (throwable instanceof java.sql.SQLException sqlException) {
            return normalizeSqlState(sqlException.getSQLState());
        }
        String state = normalizeSqlState(invokeStringGetter(throwable, "getSqlState"));
        if (!state.isEmpty()) {
            return state;
        }
        state = normalizeSqlState(invokeStringGetter(throwable, "getSQLState"));
        if (!state.isEmpty()) {
            return state;
        }
        return normalizeSqlState(invokeStringGetter(throwable, "getCode"));
    }

    private static String normalizeSqlState(String value) {
        if (value == null) {
            return "";
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? "" : trimmed.toUpperCase(java.util.Locale.ROOT);
    }

    private static boolean isTransientSqlState(String sqlState) {
        return !sqlState.isEmpty()
            && (sqlState.startsWith("08") || TRANSIENT_SQL_STATES.contains(sqlState));
    }

    private static boolean isPermanentSqlState(String sqlState) {
        return !sqlState.isEmpty()
            && (sqlState.startsWith("22")
                || sqlState.startsWith("23")
                || sqlState.startsWith("28")
                || sqlState.startsWith("42"));
    }

    private boolean isDuplicateKeyError(Throwable failure) {
        if (failure == null) {
            return false;
        }
        ArrayDeque<Throwable> pending = new ArrayDeque<>();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        pending.add(failure);
        while (!pending.isEmpty()) {
            Throwable current = pending.removeFirst();
            if (!seen.add(current)) {
                continue;
            }
            if (isDuplicateKeyThrowable(current)) {
                return true;
            }
            Throwable cause = current.getCause();
            if (cause != null) {
                pending.add(cause);
            }
            for (Throwable suppressed : current.getSuppressed()) {
                if (suppressed != null) {
                    pending.add(suppressed);
                }
            }
        }

        return false;
    }

    private boolean isRecoverablePrimaryKeyDuplicate(Throwable failure) {
        if (failure == null) {
            return false;
        }
        ArrayDeque<Throwable> pending = new ArrayDeque<>();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        pending.add(failure);
        boolean matchedMysqlDuplicate = false;
        boolean matchedPositiveMysqlPrimary = false;
        boolean matchedStandardDuplicate = false;
        while (!pending.isEmpty()) {
            Throwable current = pending.removeFirst();
            if (!seen.add(current)) {
                continue;
            }
            if (isMysqlDuplicateThrowable(current)) {
                matchedMysqlDuplicate = true;
                if (identifiesMysqlPrimaryKey(current.getMessage())
                    || identifiesMysqlPrimaryKey(invokeStringGetter(current, "getErrorMessage"))) {
                    matchedPositiveMysqlPrimary = true;
                }
            } else if (isStandardDuplicateKeyThrowable(current)) {
                matchedStandardDuplicate = true;
            }
            Throwable cause = current.getCause();
            if (cause != null) {
                pending.add(cause);
            }
            for (Throwable suppressed : current.getSuppressed()) {
                if (suppressed != null) {
                    pending.add(suppressed);
                }
            }
        }
        if (matchedMysqlDuplicate) {
            // Fail closed on MySQL 1062 / Duplicate entry errors unless PRIMARY is positively identified
            // in the quoted key token (locale-independent: MySQL keeps the index name 'PRIMARY' unlocalised).
            return matchedPositiveMysqlPrimary;
        }
        return matchedStandardDuplicate;
    }

    /**
     * Checks whether a MySQL error 1062 message positively identifies the {@code PRIMARY} key index.
     * MySQL formats {@code ER_DUP_ENTRY} in every locale with two single-quoted tokens (the duplicate
     * value followed by the index name, e.g. {@code 'orders.PRIMARY'} or {@code 'PRIMARY'}). Requiring
     * at least two single-quoted tokens prevents a data value equal to {@code 'PRIMARY'} from being
     * mistaken for the key name, and avoids English-only phrase matching so localised messages
     * (for example {@code lc_messages=de_DE}) fail closed on secondary unique keys.
     */
    private static boolean identifiesMysqlPrimaryKey(String value) {
        if (value == null || value.isBlank()) {
            return false;
        }
        int quotedTokenCount = 0;
        String lastToken = null;
        int i = 0;
        int len = value.length();
        while (i < len) {
            if (value.charAt(i) == '\'') {
                int end = value.indexOf('\'', i + 1);
                if (end < 0) {
                    break;
                }
                quotedTokenCount++;
                lastToken = value.substring(i + 1, end).trim();
                i = end + 1;
            } else {
                i++;
            }
        }
        if (quotedTokenCount < 2 || lastToken == null || lastToken.isEmpty()) {
            return false;
        }
        String lowerKey = lastToken.toLowerCase(java.util.Locale.ROOT);
        return lowerKey.equals("primary") || lowerKey.endsWith(".primary");
    }

    private boolean isDuplicateKeyThrowable(Throwable throwable) {
        return isDuplicateKeyThrowable(throwable, extractSqlState(throwable));
    }

    private boolean isDuplicateKeyThrowable(Throwable throwable, String sqlState) {
        return isMysqlDuplicateThrowable(throwable) || isStandardDuplicateKeyThrowable(throwable, sqlState);
    }

    private boolean isMysqlDuplicateThrowable(Throwable throwable) {
        if (throwable instanceof java.sql.SQLException sqlException
            && sqlException.getErrorCode() == 1062) {
            return true;
        }
        if (isMysqlDuplicateErrorCode(throwable)) {
            return true;
        }
        return hasMysqlDuplicateEntryText(throwable.getMessage())
            || hasMysqlDuplicateEntryText(invokeStringGetter(throwable, "getErrorMessage"));
    }

    private boolean isStandardDuplicateKeyThrowable(Throwable throwable) {
        return isStandardDuplicateKeyThrowable(throwable, extractSqlState(throwable));
    }

    private boolean isStandardDuplicateKeyThrowable(Throwable throwable, String sqlState) {
        if ("23505".equals(sqlState)) {
            return true;
        }
        return hasDuplicateKeyText(throwable.getMessage())
            || hasDuplicateKeyText(invokeStringGetter(throwable, "getErrorMessage"))
            || hasDuplicateKeyText(invokeStringGetter(throwable, "getConstraint"));
    }

    private boolean isMysqlDuplicateErrorCode(Throwable throwable) {
        return "1062".equals(invokeStringGetter(throwable, "getErrorCode"))
            || "1062".equals(invokeStringGetter(throwable, "getCode"));
    }

    private static boolean hasMysqlDuplicateEntryText(String value) {
        if (value == null || value.isBlank()) {
            return false;
        }
        return value.toLowerCase(java.util.Locale.ROOT).contains("duplicate entry");
    }

    private String invokeStringGetter(Throwable throwable, String methodName) {
        java.lang.reflect.Method method = findAccessibleNoArgMethod(throwable, methodName);
        if (method == null) {
            return "";
        }
        try {
            Object value = method.invoke(throwable);
            return value == null ? "" : value.toString();
        } catch (ReflectiveOperationException ignored) {
            return "";
        }
    }

    private static java.lang.reflect.Method findAccessibleNoArgMethod(Throwable throwable, String methodName) {
        Class<?> startType = throwable.getClass();
        java.lang.reflect.Method direct;
        try {
            direct = startType.getMethod(methodName);
        } catch (NoSuchMethodException ignored) {
            return null;
        }
        if (java.lang.reflect.Modifier.isStatic(direct.getModifiers())) {
            return null;
        }
        if (java.lang.reflect.Modifier.isPublic(direct.getModifiers())
            && java.lang.reflect.Modifier.isPublic(direct.getDeclaringClass().getModifiers())
            && direct.canAccess(throwable)) {
            return direct;
        }
        ArrayDeque<Class<?>> queue = new ArrayDeque<>();
        Set<Class<?>> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        queue.add(startType);
        while (!queue.isEmpty()) {
            Class<?> current = queue.removeFirst();
            if (!visited.add(current)) {
                continue;
            }
            if (java.lang.reflect.Modifier.isPublic(current.getModifiers())) {
                try {
                    java.lang.reflect.Method candidate = current.getDeclaredMethod(methodName);
                    if (java.lang.reflect.Modifier.isPublic(candidate.getModifiers())
                        && !java.lang.reflect.Modifier.isStatic(candidate.getModifiers())
                        && candidate.canAccess(throwable)) {
                        return candidate;
                    }
                } catch (NoSuchMethodException ignored) {
                    // Continue searching public superclasses/interfaces.
                }
            }
            Class<?> superclass = current.getSuperclass();
            if (superclass != null) {
                queue.add(superclass);
            }
            Collections.addAll(queue, current.getInterfaces());
        }
        return direct.canAccess(throwable) ? direct : null;
    }

    private boolean hasDuplicateKeyText(String value) {
        if (value == null || value.isBlank()) {
            return false;
        }
        String lowerValue = value.toLowerCase(java.util.Locale.ROOT);
        return lowerValue.contains("duplicate key") || lowerValue.contains("unique constraint");
    }

    @Override
    public OrderingRequirement orderingRequirement() {
        if (persistenceManager == null) {
            return OrderingRequirement.RELAXED;
        }
        return persistenceManager.orderingRequirement();
    }

    @Override
    public ThreadSafety threadSafety() {
        if (persistenceManager == null) {
            return ThreadSafety.UNSAFE;
        }
        ThreadSafety providerSafety = persistenceManager.threadSafety();
        if (providerSafety == ThreadSafety.SAFE) {
            return ThreadSafety.SAFE;
        }
        if (vertx != null && isVertxProviderSelected()) {
            return ThreadSafety.SAFE;
        }
        return ThreadSafety.UNSAFE;
    }

    private boolean isVertxProviderSelected() {
        try {
            return shouldUseVertxContext();
        } catch (IllegalStateException ignored) {
            return false;
        }
    }
}
