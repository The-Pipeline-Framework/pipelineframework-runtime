/*
 * Copyright (c) 2026 Mariano Barcia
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

package org.pipelineframework.runtime.parallel;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.regex.Pattern;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.smallrye.mutiny.subscription.Cancellable;
import org.pipelineframework.awaitable.AwaitExecutionContext;
import org.pipelineframework.awaitable.AwaitExecutionContextHolder;
import org.pipelineframework.cache.CacheStatus;
import org.pipelineframework.context.PipelineCacheStatusHolder;
import org.pipelineframework.context.PipelineContext;
import org.pipelineframework.context.PipelineContextHolder;
import org.pipelineframework.context.TransportDispatchMetadata;
import org.pipelineframework.context.TransportDispatchMetadataHolder;
import org.pipelineframework.execution.PipelineExecutionContext;
import org.pipelineframework.execution.PipelineExecutionContextHolder;
import org.pipelineframework.invocation.PipelineInvocationContext;
import org.pipelineframework.invocation.PipelineInvocationContextHolder;
import org.pipelineframework.orchestrator.TransitionDispatchScope;
import org.pipelineframework.orchestrator.TransitionDispatchScopeHolder;
import org.pipelineframework.telemetry.PipelineRunContext;
import org.pipelineframework.telemetry.PipelineRunContextHolder;

/**
 * Runtime execution barrier and thread-local context propagation for structured single-engine
 * {@code .par} fork-join steps (ADR-0098).
 *
 * <p>Every arm runs concurrently with an immutable snapshot of all active TPF execution context
 * holders plus a deterministic child {@link ParallelArmScopeHolder} value
 * ({@code <parentStepId>.par.<armName>}), and strictly restores every thread-local carrier in a
 * {@code finally} block so pooled worker threads never retain stale state.</p>
 */
public final class ParallelJoinSupport {

    /**
     * Delimiter-safe identifier segment for {@code parentStepId} and {@code armName}.
     * Disallowing {@code '.'} and {@code ':'} guarantees that flat and nested arm scopes
     * ({@code <parentStepId>.par.<armName>} and {@code <outer>.<inner>.par.<armName>})
     * are uniquely decodable and cannot collide.
     */
    private static final Pattern SAFE_SCOPE_SEGMENT = Pattern.compile("[A-Za-z0-9_-]+");

    private ParallelJoinSupport() {
    }

    private static String requireScopeSegment(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        String trimmed = value.trim();
        if (!SAFE_SCOPE_SEGMENT.matcher(trimmed).matches()) {
            throw new IllegalArgumentException(
                fieldName + " '" + trimmed + "' must contain only ASCII letters, digits, '_' or '-' "
                    + "(delimiters '.' and ':' are reserved for parallel scope encoding)");
        }
        return trimmed;
    }

    /**
     * Declarative specification of one named unary arm in a {@code .par} fork-join step.
     *
     * @param armName unique non-blank delimiter-safe arm identifier
     * @param executor reactive arm function receiving the shared fork input
     * @param <I> shared input type
     * @param <O> arm output type
     */
    public record ParallelArm<I, O>(
        String armName,
        Function<I, Uni<O>> executor
    ) {
        public ParallelArm {
            armName = requireScopeSegment(armName, "armName");
            Objects.requireNonNull(executor, "executor must not be null");
        }
    }

    /**
     * Immutable snapshot of all TPF execution context holders and TCCL for deterministic
     * fork/restore propagation across concurrent worker threads.
     */
    public record RuntimeContextSnapshot(
        Optional<PipelineContext> pipeline,
        Optional<PipelineRunContext> run,
        Optional<PipelineExecutionContext> execution,
        Optional<PipelineInvocationContext> invocation,
        Optional<AwaitExecutionContext> await,
        Optional<TransitionDispatchScope> dispatchScope,
        Optional<TransportDispatchMetadata> transportMetadata,
        Optional<CacheStatus> cacheStatus,
        Optional<String> parallelArmScope,
        ClassLoader contextClassLoader
    ) {
        /**
         * Captures all active TPF context holders on the calling thread.
         *
         * @return immutable snapshot
         */
        public static RuntimeContextSnapshot capture() {
            return new RuntimeContextSnapshot(
                Optional.ofNullable(PipelineContextHolder.get()),
                PipelineRunContextHolder.get(),
                PipelineExecutionContextHolder.get(),
                PipelineInvocationContextHolder.get(),
                Optional.ofNullable(AwaitExecutionContextHolder.get()),
                TransitionDispatchScopeHolder.get(),
                Optional.ofNullable(TransportDispatchMetadataHolder.get()),
                Optional.ofNullable(PipelineCacheStatusHolder.get()),
                ParallelArmScopeHolder.get(),
                Thread.currentThread().getContextClassLoader());
        }

        /**
         * Returns a copy of this snapshot scoped to a specific child parallel arm.
         *
         * @param childScope non-blank child arm scope identifier
         * @return scoped snapshot
         */
        public RuntimeContextSnapshot withArmScope(String childScope) {
            if (childScope == null || childScope.isBlank()) {
                throw new IllegalArgumentException("childScope must not be blank");
            }
            return new RuntimeContextSnapshot(
                pipeline,
                run,
                execution,
                invocation,
                await,
                dispatchScope,
                transportMetadata,
                cacheStatus,
                Optional.of(childScope.trim()),
                contextClassLoader);
        }

        /**
         * Installs this snapshot on the current thread and returns the prior state for
         * deterministic restoration in a {@code finally} block.
         *
         * @return previous snapshot to restore
         */
        public RuntimeContextSnapshot install() {
            RuntimeContextSnapshot previous = capture();
            apply();
            return previous;
        }

        /**
         * Restores this previously captured snapshot on the current thread.
         */
        public void restore() {
            apply();
        }

        private void apply() {
            pipeline.ifPresentOrElse(PipelineContextHolder::set, PipelineContextHolder::clear);
            run.ifPresentOrElse(PipelineRunContextHolder::set, PipelineRunContextHolder::clear);
            execution.ifPresentOrElse(PipelineExecutionContextHolder::set, PipelineExecutionContextHolder::clear);
            invocation.ifPresentOrElse(PipelineInvocationContextHolder::set, PipelineInvocationContextHolder::clear);
            await.ifPresentOrElse(AwaitExecutionContextHolder::set, AwaitExecutionContextHolder::clear);
            dispatchScope.ifPresentOrElse(TransitionDispatchScopeHolder::set, TransitionDispatchScopeHolder::clear);
            transportMetadata.ifPresentOrElse(
                TransportDispatchMetadataHolder::set, TransportDispatchMetadataHolder::clear);
            cacheStatus.ifPresentOrElse(PipelineCacheStatusHolder::set, PipelineCacheStatusHolder::clear);
            parallelArmScope.ifPresentOrElse(ParallelArmScopeHolder::set, ParallelArmScopeHolder::clear);
            Thread.currentThread().setContextClassLoader(contextClassLoader);
        }
    }

    /**
     * Executes all declared parallel arms concurrently and joins their outputs in declaration
     * order under strict all-or-fail barrier semantics.
     *
     * @param parentStepId deterministic parent fork-join step identifier
     * @param input shared unary input supplied to every arm
     * @param arms ordered list of at least two uniquely named arms
     * @param combiner pure join function receiving an immutable map keyed by arm name
     * @param <I> shared input type
     * @param <O> join output type
     * @return reactive {@link Uni} completing with the joined output or failing if any arm fails
     */
    public static <I, O> Uni<O> combineAll(
        String parentStepId,
        I input,
        List<? extends ParallelArm<I, ?>> arms,
        Function<Map<String, Object>, O> combiner
    ) {
        String trimmedStepId = requireScopeSegment(parentStepId, "parentStepId");
        Objects.requireNonNull(arms, "arms must not be null");
        Objects.requireNonNull(combiner, "combiner must not be null");
        if (arms.size() < 2) {
            throw new IllegalArgumentException(
                "Parallel fork-join '" + trimmedStepId + "' requires at least 2 arms");
        }
        Set<String> seen = new LinkedHashSet<>();
        for (ParallelArm<I, ?> arm : arms) {
            Objects.requireNonNull(arm, "arm must not be null");
            if (!seen.add(arm.armName())) {
                throw new IllegalArgumentException(
                    "Duplicate parallel arm name '" + arm.armName() + "' in step '" + trimmedStepId + "'");
            }
        }
        List<ParallelArm<I, ?>> orderedArms = List.copyOf(arms);

        return Uni.createFrom().deferred(() -> {
            RuntimeContextSnapshot parentSnapshot = RuntimeContextSnapshot.capture();
            String scopePrefix = parentSnapshot.parallelArmScope()
                .map(existing -> existing + "." + trimmedStepId + ".par.")
                .orElse(trimmedStepId + ".par.");

            List<Uni<Object>> armUnis = new ArrayList<>(orderedArms.size());
            for (ParallelArm<I, ?> arm : orderedArms) {
                RuntimeContextSnapshot armSnapshot = parentSnapshot.withArmScope(scopePrefix + arm.armName());
                armUnis.add(runArm(arm, input, armSnapshot));
            }

            return Uni.combine().all().unis(armUnis).with(values -> {
                Map<String, Object> joined = new LinkedHashMap<>(orderedArms.size());
                for (int i = 0; i < orderedArms.size(); i++) {
                    joined.put(orderedArms.get(i).armName(), values.get(i));
                }
                RuntimeContextSnapshot previous = parentSnapshot.install();
                try {
                    return combiner.apply(Collections.unmodifiableMap(joined));
                } finally {
                    previous.restore();
                }
            });
        });
    }

    private static <I> Uni<Object> runArm(
        ParallelArm<I, ?> arm,
        I input,
        RuntimeContextSnapshot armSnapshot
    ) {
        return Uni.createFrom().emitter(emitter -> {
            AtomicBoolean terminated = new AtomicBoolean(false);
            AtomicReference<Cancellable> subscription = new AtomicReference<>();
            emitter.onTermination(() -> {
                terminated.set(true);
                Cancellable active = subscription.getAndSet(null);
                if (active != null) {
                    active.cancel();
                }
            });
            try {
                Infrastructure.getDefaultWorkerPool().execute(() -> {
                    if (terminated.get()) {
                        return;
                    }
                    RuntimeContextSnapshot previous = armSnapshot.install();
                    try {
                        Uni<?> armUni = Objects.requireNonNull(
                            arm.executor().apply(input),
                            () -> "Parallel arm '" + arm.armName() + "' returned null Uni");
                        Cancellable cancellable = armUni.subscribe().with(
                            emitter::complete,
                            emitter::fail);
                        if (terminated.get()) {
                            cancellable.cancel();
                        } else {
                            subscription.set(cancellable);
                            if (terminated.get()) {
                                Cancellable late = subscription.getAndSet(null);
                                if (late != null) {
                                    late.cancel();
                                }
                            }
                        }
                    } catch (Throwable failure) {
                        emitter.fail(failure);
                    } finally {
                        previous.restore();
                    }
                });
            } catch (Throwable rejected) {
                emitter.fail(rejected);
            }
        });
    }
}
