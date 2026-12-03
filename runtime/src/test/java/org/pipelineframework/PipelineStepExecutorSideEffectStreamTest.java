/*
 * Copyright (c) 2023-2026 Mariano Barcia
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

package org.pipelineframework;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.AssertSubscriber;
import org.junit.jupiter.api.Test;
import org.pipelineframework.branching.BranchExecutionTracker;
import org.pipelineframework.branching.PipelineBranchingRegistry;
import org.pipelineframework.branching.StepBranchingDescriptor;
import org.pipelineframework.cache.CacheReadBypass;
import org.pipelineframework.config.ParallelismPolicy;
import org.pipelineframework.config.StepConfig;
import org.pipelineframework.parallelism.OrderingRequirement;
import org.pipelineframework.parallelism.ParallelismHints;
import org.pipelineframework.parallelism.ThreadSafety;
import org.pipelineframework.step.StepSideEffect;
import org.pipelineframework.telemetry.PipelineStepTelemetry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PipelineStepExecutorSideEffectStreamTest {

    static class StreamAwareSideEffectStep implements StepSideEffect<String>, ParallelismHints, CacheReadBypass {
        final AtomicInteger unaryCalls = new AtomicInteger();
        final AtomicInteger streamCalls = new AtomicInteger();
        private final boolean streamEnabled;
        private final OrderingRequirement ordering;
        private final ThreadSafety threadSafety;

        StreamAwareSideEffectStep(boolean streamEnabled, OrderingRequirement ordering, ThreadSafety threadSafety) {
            this.streamEnabled = streamEnabled;
            this.ordering = ordering;
            this.threadSafety = threadSafety;
        }

        @Override
        public Uni<String> applyOneToOne(String input) {
            unaryCalls.incrementAndGet();
            return Uni.createFrom().item(input);
        }

        @Override
        public boolean supportsStreamExecution() {
            return streamEnabled;
        }

        @Override
        public Multi<String> applyStream(Multi<String> inputs) {
            streamCalls.incrementAndGet();
            return inputs;
        }

        @Override
        public OrderingRequirement orderingRequirement() {
            return ordering;
        }

        @Override
        public ThreadSafety threadSafety() {
            return threadSafety;
        }

        @Override
        public StepConfig effectiveConfig() {
            return new StepConfig();
        }

        @Override
        public void initialiseWithConfig(StepConfig config) {
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void routesMultiInputsToStreamPathAndScalarUniInputsToUnaryPath() {
        PipelineStepExecutor executor = new PipelineStepExecutor();
        StreamAwareSideEffectStep step = new StreamAwareSideEffectStep(
            true, OrderingRequirement.RELAXED, ThreadSafety.SAFE);

        // 1) Multi stream (e.g., pre-await ONE_TO_MANY page or live handoff) uses applyStream.
        Object multiResult = executor.applyStep(
            step,
            Multi.createFrom().items("a", "b", "c"),
            ParallelismPolicy.AUTO,
            64,
            PipelineStepTelemetry.of(null, null),
            null,
            null,
            null);
        List<String> streamItems = ((Multi<String>) multiResult).collect().asList().await().indefinitely();
        assertEquals(List.of("a", "b", "c"), streamItems);
        assertEquals(1, step.streamCalls.get());
        assertEquals(0, step.unaryCalls.get());

        // 2) Scalar Uni (e.g., itemized await durable child continuation) uses applyOneToOne directly.
        Object uniResult = executor.applyStep(
            step,
            Uni.createFrom().item("scalar-child"),
            ParallelismPolicy.AUTO,
            64,
            PipelineStepTelemetry.of(null, null),
            null,
            null,
            null);
        String scalarItem = ((Uni<String>) uniResult).await().indefinitely();
        assertEquals("scalar-child", scalarItem);
        assertEquals(1, step.streamCalls.get());
        assertEquals(1, step.unaryCalls.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    void fallsBackToUnaryPathWhenStreamExecutionIsDisabledAndEnforcesUnsafeHint() {
        PipelineStepExecutor executor = new PipelineStepExecutor();
        StreamAwareSideEffectStep unaryOnly = new StreamAwareSideEffectStep(
            false, OrderingRequirement.RELAXED, ThreadSafety.SAFE);

        Object result = executor.applyStep(
            unaryOnly,
            Multi.createFrom().items("x", "y"),
            ParallelismPolicy.AUTO,
            64,
            PipelineStepTelemetry.of(null, null),
            null,
            null,
            null);
        List<String> items = ((Multi<String>) result).collect().asList().await().indefinitely();
        assertEquals(List.of("x", "y"), items);
        assertEquals(0, unaryOnly.streamCalls.get());
        assertEquals(2, unaryOnly.unaryCalls.get());

        // ThreadSafety.UNSAFE must still fail fast under non-SEQUENTIAL policy even on stream-capable steps.
        StreamAwareSideEffectStep unsafeStep = new StreamAwareSideEffectStep(
            true, OrderingRequirement.RELAXED, ThreadSafety.UNSAFE);
        assertThrows(IllegalStateException.class, () -> executor.applyStep(
            unsafeStep,
            Multi.createFrom().items("x"),
            ParallelismPolicy.PARALLEL,
            64,
            PipelineStepTelemetry.of(null, null),
            null,
            null,
            null));
    }

    @Test
    @SuppressWarnings("unchecked")
    void routesBranchAwareAllApplicableMultiToStreamPath() {
        List<String> observed = new CopyOnWriteArrayList<>();
        StreamAwareSideEffectStep step = new StreamAwareSideEffectStep(
            true, OrderingRequirement.RELAXED, ThreadSafety.SAFE) {
            @Override
            public Multi<String> applyStream(Multi<String> inputs) {
                streamCalls.incrementAndGet();
                return inputs.onItem().invoke(observed::add);
            }
        };
        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            -1,
            "PersistenceObserver",
            step.getClass().getName(),
            String.class.getName(),
            String.class,
            List.of("String"),
            List.of(String.class.getName()),
            List.of(String.class),
            List.of(),
            List.of(),
            List.of(),
            false,
            true);
        PipelineBranchingRegistry registry = new PipelineBranchingRegistry() {
            @Override
            public Optional<StepBranchingDescriptor> descriptorFor(Class<?> stepClass) {
                return Optional.of(descriptor);
            }
        };
        BranchExecutionTracker tracker = new BranchExecutionTracker();
        PipelineStepExecutor executor = new PipelineStepExecutor();
        executor.branchingRegistry = registry;

        Object result = executor.applyStep(
            step,
            Multi.createFrom().items("r1", "r2", "r3"),
            ParallelismPolicy.AUTO,
            64,
            PipelineStepTelemetry.of(null, null),
            null,
            null,
            null,
            "$root",
            -1,
            Optional.empty(),
            tracker);

        List<Object> items = ((Multi<Object>) result).collect().asList().await().indefinitely();
        assertEquals(List.of("r1", "r2", "r3"), items);
        assertEquals(List.of("r1", "r2", "r3"), observed);
        assertEquals(1, step.streamCalls.get());
        assertEquals(0, step.unaryCalls.get());
        assertFalse(tracker.wasLastStepSkipped("r1"));
        assertFalse(tracker.wasLastStepSkipped("r3"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void preservesSkippedItemsAndStrictDemandInBranchAwareStreamSideEffect() {
        List<String> persisted = new CopyOnWriteArrayList<>();
        StreamAwareSideEffectStep step = new StreamAwareSideEffectStep(
            true, OrderingRequirement.RELAXED, ThreadSafety.SAFE) {
            @Override
            public Multi<String> applyStream(Multi<String> inputs) {
                streamCalls.incrementAndGet();
                return inputs.onItem().invoke(persisted::add);
            }
        };
        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            -1,
            "BranchPersistenceObserver",
            step.getClass().getName(),
            String.class.getName(),
            String.class,
            List.of("String"),
            List.of(String.class.getName()),
            List.of(String.class),
            List.of(),
            List.of(),
            List.of(),
            false,
            true);
        PipelineBranchingRegistry registry = new PipelineBranchingRegistry() {
            @Override
            public Optional<StepBranchingDescriptor> descriptorFor(Class<?> stepClass) {
                return Optional.of(descriptor);
            }
        };
        BranchExecutionTracker tracker = new BranchExecutionTracker();
        Integer skipped101 = Integer.valueOf(101);
        Integer skipped202 = Integer.valueOf(202);
        String previouslySkipped = new String("skip-me");
        tracker.recordSkipped(previouslySkipped);

        PipelineStepExecutor executor = new PipelineStepExecutor();
        executor.branchingRegistry = registry;
        Multi<Object> input = Multi.createFrom().items(skipped101, "ok-1", previouslySkipped, "ok-2", skipped202);
        Multi<Object> result = (Multi<Object>) executor.applyStep(
            step,
            input,
            ParallelismPolicy.AUTO,
            64,
            PipelineStepTelemetry.of(null, null),
            null,
            null,
            null,
            "$root",
            -1,
            Optional.empty(),
            tracker);

        AssertSubscriber<Object> sub = result.subscribe().withSubscriber(AssertSubscriber.create(0));
        List<Object> received = new ArrayList<>();
        for (int expectedCount = 1; expectedCount <= 5; expectedCount++) {
            sub.request(1);
            assertEquals(expectedCount, sub.getItems().size());
            received.add(sub.getItems().get(expectedCount - 1));
        }
        sub.request(1);
        sub.assertCompleted();

        assertEquals(List.of(skipped101, "ok-1", previouslySkipped, "ok-2", skipped202), received);
        assertEquals(List.of("ok-1", "ok-2"), persisted);
        assertEquals(1, step.streamCalls.get());
        assertEquals(0, step.unaryCalls.get());
        assertTrue(tracker.wasLastStepSkipped(skipped101));
        assertTrue(tracker.wasLastStepSkipped(previouslySkipped));
        assertTrue(tracker.wasLastStepSkipped(skipped202));
        assertFalse(tracker.wasLastStepSkipped("ok-1"));
        assertFalse(tracker.wasLastStepSkipped("ok-2"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void completesCleanlyWhenAllItemsAreSkippedInBranchAwareStreamSideEffect() {
        List<String> persisted = new CopyOnWriteArrayList<>();
        StreamAwareSideEffectStep step = new StreamAwareSideEffectStep(
            true, OrderingRequirement.RELAXED, ThreadSafety.SAFE) {
            @Override
            public Multi<String> applyStream(Multi<String> inputs) {
                streamCalls.incrementAndGet();
                return inputs.onItem().invoke(persisted::add);
            }
        };
        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            -1,
            "BranchPersistenceObserver",
            step.getClass().getName(),
            String.class.getName(),
            String.class,
            List.of("String"),
            List.of(String.class.getName()),
            List.of(String.class),
            List.of(),
            List.of(),
            List.of(),
            false,
            true);
        PipelineBranchingRegistry registry = new PipelineBranchingRegistry() {
            @Override
            public Optional<StepBranchingDescriptor> descriptorFor(Class<?> stepClass) {
                return Optional.of(descriptor);
            }
        };
        PipelineStepExecutor executor = new PipelineStepExecutor();
        executor.branchingRegistry = registry;

        Multi<Object> result = (Multi<Object>) executor.applyStep(
            step,
            Multi.createFrom().items(1, 2, 3),
            ParallelismPolicy.AUTO,
            64,
            PipelineStepTelemetry.of(null, null),
            null,
            null,
            null,
            "$root",
            -1,
            Optional.empty(),
            new BranchExecutionTracker());

        assertEquals(List.of(1, 2, 3), result.collect().asList().await().indefinitely());
        assertTrue(persisted.isEmpty());
        assertEquals(1, step.streamCalls.get());
        assertEquals(0, step.unaryCalls.get());
    }
}
