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
import io.smallrye.common.vertx.ContextLocals;
import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.Cancellable;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import org.jboss.logging.Logger;
import org.pipelineframework.blocking.BlockingExecutions;
import org.pipelineframework.config.PipelineConfig;
import org.pipelineframework.config.StepConfig;
import org.pipelineframework.parallelism.OrderingRequirement;
import org.pipelineframework.parallelism.ParallelismHints;
import org.pipelineframework.parallelism.ThreadSafety;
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
                    + ". Value must be >= 1 (set to 1 or set persistence.batch.enabled=false to disable batching).");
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
        Uni<List<Object>> batchWrite = withStreamRetry(
            () -> executeWithProviderContext(() -> persistenceManager.persistBatch(immutableReps)),
            retryPolicy,
            true);
        return batchWrite
            .onItem().transform(ignored -> DemandDrivenBatchOperator.BatchOutcome.success(items))
            .onFailure().recoverWithUni(failure -> handleBatchFailure(items, immutableReps, failure, retryPolicy));
    }

    private Uni<DemandDrivenBatchOperator.BatchOutcome<T>> handleBatchFailure(
        List<T> items,
        List<Object> representations,
        Throwable failure,
        Optional<StreamRetryPolicy> retryPolicy
    ) {
        if (failure instanceof PartialBatchPersistenceException partial) {
            int committedCount = Math.min(partial.committedEntities().size(), items.size());
            List<T> alreadyCommitted = items.subList(0, committedCount);
            Throwable cause = partial.getCause() != null ? partial.getCause() : partial;
            if (isTransientDbError(cause)) {
                logger.error("Transient database error while persisting partial batch", cause);
                return Uni.createFrom().item(
                    DemandDrivenBatchOperator.BatchOutcome.partialFailure(alreadyCommitted, cause));
            }
            List<T> remaining = items.subList(committedCount, items.size());
            return persistItemsIndividually(remaining, alreadyCommitted, retryPolicy);
        }
        if (isTransientDbError(failure)) {
            logger.error("Transient database error while persisting batch", failure);
            return Uni.createFrom().failure(failure);
        }
        PersistenceDuplicateKeyPolicy policy =
            PersistenceDuplicateKeyPolicy.fromConfig(config != null ? config.duplicateKey() : null);
        if (isDuplicateKeyError(failure) && policy == PersistenceDuplicateKeyPolicy.UPSERT) {
            logger.debugf("Duplicate key detected in persistence batch of %d items; retrying batch with UPSERT",
                items.size());
            Uni<List<Object>> upsertWrite = withStreamRetry(
                () -> executeWithProviderContext(() -> persistenceManager.persistOrUpdateBatch(representations)),
                retryPolicy,
                true);
            return upsertWrite
                .onItem().transform(ignored -> DemandDrivenBatchOperator.BatchOutcome.success(items))
                .onFailure().recoverWithUni(upsertFailure -> {
                    if (upsertFailure instanceof PartialBatchPersistenceException partial) {
                        int committedCount = Math.min(partial.committedEntities().size(), items.size());
                        List<T> alreadyCommitted = items.subList(0, committedCount);
                        Throwable cause = partial.getCause() != null ? partial.getCause() : partial;
                        if (isTransientDbError(cause)) {
                            return Uni.createFrom().item(
                                DemandDrivenBatchOperator.BatchOutcome.partialFailure(alreadyCommitted, cause));
                        }
                        return persistItemsIndividually(
                            items.subList(committedCount, items.size()), alreadyCommitted, retryPolicy);
                    }
                    return isTransientDbError(upsertFailure)
                        ? Uni.createFrom().failure(upsertFailure)
                        : persistItemsIndividually(items, List.of(), retryPolicy);
                });
        }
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
            if (transientBatchOnly && !isTransientDbError(failure)) {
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

    private <R> Uni<R> executeWithProviderContext(Supplier<Uni<R>> operationSupplier) {
        return Uni.createFrom().deferred(() -> {
            boolean useVertx = shouldUseVertxContext();
            boolean providerSafe = persistenceManager.threadSafety() == ThreadSafety.SAFE;
            if (!useVertx) {
                return runOnBlockingContext(operationSupplier);
            }
            return providerSafe && hasManagedReactiveContext()
                ? operationSupplier.get()
                : runOnVertxContext(operationSupplier);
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
        java.util.Objects.requireNonNull(representation, "representation must not be null");
        logger.debugf("Using persistenceManager: %s to persist item of type: %s",
            persistenceManager != null ? persistenceManager.getClass().getName() : "null",
            representation.getClass().getName());
        if (persistenceManager == null) {
            return Uni.createFrom().failure(new IllegalStateException("PersistenceManager is not available"));
        }
        Uni<R> persistUni;
        try {
            boolean useVertx = shouldUseVertxContext();
            boolean providerSafe = persistenceManager.threadSafety() == ThreadSafety.SAFE;
            persistUni = !useVertx
                ? persistOnBlockingContext(representation)
                : (providerSafe && hasManagedReactiveContext()
                    ? persistenceManager.persist(representation)
                    : persistOnVertxContext(representation));
        } catch (IllegalStateException failure) {
            persistUni = Uni.createFrom().failure(failure);
        }
        return persistUni
            .onFailure(this::isDuplicateKeyError)
            .recoverWithUni(failure -> handleDuplicateKey(representation, failure))
            .onItem().invoke(result -> logger.debugf("Successfully persisted entity: %s", result != null ? result.getClass().getName() : "null"))
            .onFailure().invoke(failure -> logger.error("Failed to persist entity", failure))
            .onFailure().transform(failure -> isTransientDbError(failure)
                ? failure
                : new NonRetryableException("Non-transient persistence error", failure));
    }

    /** Invoke blocking persistence providers away from a caller's Vert.x event-loop context. */
    private <R> Uni<R> persistOnBlockingContext(R representation) {
        return runOnBlockingContext(() -> persistenceManager.persist(representation));
    }

    private <R> Uni<R> runOnBlockingContext(Supplier<Uni<R>> operationSupplier) {
        return BlockingExecutions.supply(this, operationSupplier)
            .chain(operation -> operation);
    }

    /**
     * Determine whether the current Vert.x context is a managed reactive context suitable for direct persistence.
     * <p>
     * `@return` {`@code` true} if a duplicated Vert.x context exists and has the session-on-demand flag set,
     *         {`@code` false} otherwise.
     */
    private boolean hasManagedReactiveContext() {
        Context context = Vertx.currentContext();
        return context != null
            && VertxContext.isDuplicatedContext(context)
            && Boolean.TRUE.equals(ContextLocals.get(context, PersistenceConstants.SESSION_ON_DEMAND_KEY, null));
    }

    /**
     * Determine whether persistence operations should run inside a Vert.x context based on configuration.
     *
     * If no provider class is configured or the configured value is blank, this defaults to using a Vert.x context.
     * Returns `false` when the provider is configured as the vthread provider, and `true` when configured as the reactive provider.
     *
     * @return true if persistence should use a Vert.x context, false otherwise
     * @throws IllegalStateException if the configured provider class is not recognized (supported values are
     *                               PersistenceConstants.REACTIVE_PROVIDER_CLASS and PersistenceConstants.VTHREAD_PROVIDER_CLASS)
     */
    private boolean shouldUseVertxContext() {
        if (config == null || config.providerClass().isEmpty()) {
            return true;
        }
        String configured = config.providerClass().orElse("").trim();
        if (configured.isBlank()) {
            return true;
        }
        if (configured.equals(PersistenceConstants.VTHREAD_PROVIDER_CLASS)
            || configured.equals(PersistenceConstants.VTHREAD_PROVIDER_SIMPLE)) {
            return false;
        }
        if (configured.equals(PersistenceConstants.REACTIVE_PROVIDER_CLASS)
            || configured.equals(PersistenceConstants.REACTIVE_PROVIDER_SIMPLE)
            || configured.equals(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_CLASS)
            || configured.equals(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_SIMPLE)) {
            return true;
        }
        throw new IllegalStateException(
            "Unknown persistence.provider.class value '" + configured + "'. "
                + "Supported values are "
                + PersistenceConstants.REACTIVE_PROVIDER_CLASS + ", "
                + PersistenceConstants.STATELESS_REACTIVE_PROVIDER_CLASS + ", and "
                + PersistenceConstants.VTHREAD_PROVIDER_CLASS + ".");
    }

    /**
     * Persist the given item inside a duplicated Vert.x context when Vert.x is available; otherwise delegate to the persistence manager.
     *
     * The duplicated context is marked as safe and a session-local flag is set for the duration of the operation. If the persistence does not emit an item within the configured Vert.x context timeout, the returned Uni fails.
     *
     * @return a Uni that emits the persisted item on success, or fails with the underlying error or a timeout error if no item is emitted within the configured timeout
     */
    private <R> Uni<R> persistOnVertxContext(R item) {
        return runOnVertxContext(() -> persistenceManager.persist(item));
    }

    private <R> Uni<R> runOnVertxContext(Supplier<Uni<R>> operationSupplier) {
        if (vertx == null) {
            return operationSupplier.get();
        }
        int timeoutSeconds = config != null ? config.vertxContextTimeoutSeconds() : 30;
        if (timeoutSeconds < 1) {
            return Uni.createFrom().failure(new IllegalStateException(
                "Invalid persistence.vertx-context-timeout-seconds=" + timeoutSeconds
                    + ". Value must be >= 1."));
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
                    ContextLocals.remove(context, PersistenceConstants.SESSION_ON_DEMAND_KEY);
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
                    ContextLocals.put(context, PersistenceConstants.SESSION_ON_DEMAND_KEY, Boolean.TRUE);
                    try {
                        Cancellable subscription = operationSupplier.get()
                            .subscribe().with(result -> {
                                ContextLocals.remove(context, PersistenceConstants.SESSION_ON_DEMAND_KEY);
                                emitter.complete(result);
                            }, failure -> {
                                ContextLocals.remove(context, PersistenceConstants.SESSION_ON_DEMAND_KEY);
                                emitter.fail(failure);
                            });
                        if (terminated[0]) {
                            subscription.cancel();
                        } else {
                            subscriptionRef.set(subscription);
                        }
                    } catch (Throwable t) {
                        ContextLocals.remove(context, PersistenceConstants.SESSION_ON_DEMAND_KEY);
                        emitter.fail(t);
                    }
                }
            });
        }).ifNoItem().after(Duration.ofSeconds(timeoutSeconds)).fail();
    }

    /**
     * Handle a duplicate-key persistence error according to the configured duplicate-key policy.
     *
     * @param item    the original entity that was being persisted
     * @param failure the original failure that indicates a duplicate-key condition
     * @return a Uni that:
     *         - emits the original `item` when the policy is IGNORE,
     *         - performs an upsert and then emits the original `item` when the policy is UPSERT,
     *         - fails with the original `failure` when the policy is FAIL
     */
    private <R> Uni<R> handleDuplicateKey(R item, Throwable failure) {
        String policyValue = config != null ? config.duplicateKey() : null;
        PersistenceDuplicateKeyPolicy policy = PersistenceDuplicateKeyPolicy.fromConfig(policyValue);
        return switch (policy) {
            case IGNORE -> Uni.createFrom().item(item);
            case UPSERT -> persistenceManager.persistOrUpdate(item).replaceWith(item);
            case FAIL -> Uni.createFrom().failure(failure);
        };
    }

    /**
     * Determines whether a Throwable represents a transient database connectivity issue.
     *
     * @param failure the throwable to inspect; walks the cause chain checking each message and type for transient DB indicators
     * @return {@code true} if any exception in the cause chain has a message containing "connection refused", "connection closed",
     * "timeout", "connection reset", "communications link failure" (case-insensitive) or is of a known transient exception type,
     * {@code false} otherwise
     */
    protected boolean isTransientDbError(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            // Check if the current exception is of a known transient type
            if (isKnownTransientExceptionType(current)) {
                return true;
            }

            // Check for transient indicators in the message (case-insensitive)
            String msg = current.getMessage();
            if (msg != null) {
                String lowerMsg = msg.toLowerCase();
                if (lowerMsg.contains("connection refused")
                    || lowerMsg.contains("connection closed")
                    || lowerMsg.contains("timeout")
                    || lowerMsg.contains("connection reset")
                    || lowerMsg.contains("communications link failure")) {
                    return true;
                }
            }

            // Move to the cause
            current = current.getCause();

            // Prevent infinite loops if there's a circular cause
            if (current == failure) {
                break;
            }
        }

        return false;
    }

    /**
     * Determines if the given exception is of a type that indicates a transient database error.
     *
     * @param throwable the exception to check
     * @return true if the exception type is known to indicate transient database errors
     */
    private boolean isKnownTransientExceptionType(Throwable throwable) {
        // SQL transient exceptions
        if (throwable instanceof java.sql.SQLTransientException) {
            return true;
        }

        // Hibernate Reactive specific transient exceptions (if they exist)
        // Check for common Hibernate and database driver transient exceptions
        String throwableClassName = throwable.getClass().getName();
        if (throwableClassName.contains("hibernate") &&
            (throwableClassName.toLowerCase().contains("transient")
                || throwableClassName.toLowerCase().contains("connection")
                || throwableClassName.toLowerCase().contains("timeout"))) {
            return true;
        }

        // PostgreSQL-specific connection-related exceptions
        if (throwableClassName.equals("org.postgresql.util.PSQLException")) {
            // Check for SQL state codes that indicate connection issues
            // 08xxx = Connection Exception
            try {
                java.lang.reflect.Method getSQLStateMethod = throwable.getClass().getMethod("getSQLState");
                Object result = getSQLStateMethod.invoke(throwable);
                if (result != null) {
                    String sqlState = result.toString();
                    if (sqlState != null && sqlState.startsWith("08")) {
                        return true;
                    }
                }
            } catch (Exception e) {
                // If we can't access the SQL state through reflection, fall back to message inspection
                String message = throwable.getMessage();
                if (message != null) {
                    String lowerMessage = message.toLowerCase();
                    // Check for connection-related keywords in PostgreSQL exception messages
                    if (lowerMessage.contains("connection refused") ||
                        lowerMessage.contains("connection closed") ||
                        lowerMessage.contains("connection lost") ||
                        lowerMessage.contains("terminating connection") ||
                        lowerMessage.contains("connection timeout")) {
                        return true;
                    }
                }
            }
            return false; // Only return true for actual connection-related PSQLExceptions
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
                    String lowerMessage = message.toLowerCase();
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

    private boolean isDuplicateKeyThrowable(Throwable throwable) {
        if (throwable instanceof java.sql.SQLException sqlException
            && isDuplicateKeySqlState(sqlException.getSQLState())) {
            return true;
        }
        if (hasDuplicateKeySqlState(throwable, "getSQLState")
            || hasDuplicateKeySqlState(throwable, "getSqlState")
            || hasDuplicateKeySqlState(throwable, "getCode")) {
            return true;
        }
        return hasDuplicateKeyText(throwable.getMessage())
            || hasDuplicateKeyText(invokeStringGetter(throwable, "getErrorMessage"))
            || hasDuplicateKeyText(invokeStringGetter(throwable, "getConstraint"));
    }

    private boolean hasDuplicateKeySqlState(Throwable throwable, String methodName) {
        String value = invokeStringGetter(throwable, methodName);
        return isDuplicateKeySqlState(value);
    }

    private boolean isDuplicateKeySqlState(String value) {
        return "23505".equals(value);
    }

    private String invokeStringGetter(Throwable throwable, String methodName) {
        try {
            java.lang.reflect.Method method = throwable.getClass().getMethod(methodName);
            Object value = method.invoke(throwable);
            return value == null ? "" : value.toString();
        } catch (ReflectiveOperationException ignored) {
            return "";
        }
    }

    private boolean hasDuplicateKeyText(String value) {
        if (value == null || value.isBlank()) {
            return false;
        }
        String lowerValue = value.toLowerCase();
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
