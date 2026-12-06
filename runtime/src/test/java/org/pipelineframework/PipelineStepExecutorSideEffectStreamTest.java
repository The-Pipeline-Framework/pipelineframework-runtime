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

    @Test
    @SuppressWarnings("unchecked")
    void identityStreamTerminalMismatchDeliversFailureInsteadOfHanging() {
        StreamAwareSideEffectStep identityStep = new StreamAwareSideEffectStep(
            true, OrderingRequirement.RELAXED, ThreadSafety.SAFE);
        StepBranchingDescriptor terminalDescriptor = new StepBranchingDescriptor(
            0,
            "TerminalIdentityObserver",
            identityStep.getClass().getName(),
            String.class.getName(),
            String.class,
            List.of("String"),
            List.of(String.class.getName()),
            List.of(String.class),
            List.of(),
            List.of(),
            List.of(),
            true,
            false);
        PipelineBranchingRegistry registry = new PipelineBranchingRegistry() {
            @Override
            public Optional<StepBranchingDescriptor> descriptorFor(Class<?> stepClass) {
                return Optional.of(terminalDescriptor);
            }
        };
        PipelineStepExecutor executor = new PipelineStepExecutor();
        executor.branchingRegistry = registry;

        Multi<Object> result = (Multi<Object>) executor.applyStep(
            identityStep,
            Multi.createFrom().items(999),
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

        AssertSubscriber<Object> sub = result.subscribe().withSubscriber(AssertSubscriber.create(4));
        sub.assertFailedWith(org.pipelineframework.branching.PipelineBranchRoutingException.class);
    }

    @Test
    @SuppressWarnings("unchecked")
    void preservesArrivalOrderWhenSkipFollowsAsynchronousApplicableItem() {
        java.util.concurrent.CompletableFuture<String> asyncFirst = new java.util.concurrent.CompletableFuture<>();
        StreamAwareSideEffectStep asyncStep = new StreamAwareSideEffectStep(
            true, OrderingRequirement.RELAXED, ThreadSafety.SAFE) {
            @Override
            public Multi<String> applyStream(Multi<String> inputs) {
                streamCalls.incrementAndGet();
                return inputs.onItem().transformToUniAndConcatenate(item ->
                    Uni.createFrom().completionStage(() -> asyncFirst));
            }
        };
        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            -1,
            "OrderedObserver",
            asyncStep.getClass().getName(),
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

        Integer skippedSecond = Integer.valueOf(777);
        Multi<Object> result = (Multi<Object>) executor.applyStep(
            asyncStep,
            Multi.createFrom().items("A", skippedSecond),
            ParallelismPolicy.SEQUENTIAL,
            1,
            PipelineStepTelemetry.of(null, null),
            null,
            null,
            null,
            "$root",
            -1,
            Optional.empty(),
            new BranchExecutionTracker());

        AssertSubscriber<Object> sub = result.subscribe().withSubscriber(AssertSubscriber.create(2));
        // Skipped item B must not overtake pending applicable item A.
        assertTrue(sub.getItems().isEmpty(), "Skipped item must wait behind earlier in-flight applicable item");

        asyncFirst.complete("A");
        sub.assertCompleted();
        assertEquals(List.of("A", skippedSecond), sub.getItems());
    }

    @Test
    @SuppressWarnings("unchecked")
    void allowsBoundedInputLookaheadWhenStreamAdapterBatchesTwoItemsUnderRequestOne() {
        StreamAwareSideEffectStep batchTwoStep = new StreamAwareSideEffectStep(
            true, OrderingRequirement.RELAXED, ThreadSafety.SAFE) {
            @Override
            public Multi<String> applyStream(Multi<String> inputs) {
                streamCalls.incrementAndGet();
                return inputs.group().intoLists().of(2)
                    .onItem().transformToMultiAndConcatenate(list -> Multi.createFrom().iterable(list));
            }
        };
        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            -1,
            "BatchTwoObserver",
            batchTwoStep.getClass().getName(),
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
            batchTwoStep,
            Multi.createFrom().items("a1", "a2"),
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

        AssertSubscriber<Object> sub = result.subscribe().withSubscriber(AssertSubscriber.create(0));
        sub.request(1);
        assertEquals(List.of("a1"), sub.getItems());
        sub.request(1);
        assertEquals(List.of("a1", "a2"), sub.getItems());
        sub.request(1);
        sub.assertCompleted();
    }

    static class CommandStreamSideEffectStep extends StreamAwareSideEffectStep
        implements org.pipelineframework.command.CommandStep {
        CommandStreamSideEffectStep() {
            super(true, OrderingRequirement.RELAXED, ThreadSafety.SAFE);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void rejectsCommandStepUnderSkipIfPresentOnStreamPath() {
        PipelineStepExecutor executor = new PipelineStepExecutor();
        CommandStreamSideEffectStep step = new CommandStreamSideEffectStep();
        org.pipelineframework.context.PipelineContext ctx =
            new org.pipelineframework.context.PipelineContext("v1", null, org.pipelineframework.cache.CachePolicy.SKIP_IF_PRESENT.name());

        Object result = executor.applyStep(
            step,
            Multi.createFrom().items("a", "b"),
            ParallelismPolicy.AUTO,
            64,
            PipelineStepTelemetry.of(null, null),
            null,
            ctx,
            null);

        assertTrue(result instanceof Multi<?>, "Command SKIP_IF_PRESENT rejection on Multi must return a failed Multi");
        AssertSubscriber<Object> sub = ((Multi<Object>) result).subscribe().withSubscriber(AssertSubscriber.create(4));
        sub.assertFailedWith(org.pipelineframework.cache.CachePolicyViolation.class);
        assertEquals(0, step.streamCalls.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    void preservesExplicitInvocationContextOnDeferredBranchAwareStreamSubscription() {
        java.util.concurrent.atomic.AtomicReference<Optional<org.pipelineframework.invocation.PipelineInvocationContext>> captured =
            new java.util.concurrent.atomic.AtomicReference<>(Optional.empty());
        StreamAwareSideEffectStep step = new StreamAwareSideEffectStep(
            true, OrderingRequirement.RELAXED, ThreadSafety.SAFE) {
            @Override
            public Multi<String> applyStream(Multi<String> inputs) {
                streamCalls.incrementAndGet();
                captured.set(org.pipelineframework.invocation.PipelineInvocationContextHolder.get());
                return inputs;
            }
        };
        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            -1,
            "ContextObserver",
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

        org.pipelineframework.invocation.PipelineInvocationContext explicitCtx =
            org.pipelineframework.invocation.PipelineInvocationContext.root(4);
        // applyStep runs with NO ambient ThreadLocal invocation context; subscription happens later.
        Multi<Object> result = (Multi<Object>) executor.applyStep(
            step,
            Multi.createFrom().items("x"),
            ParallelismPolicy.AUTO,
            64,
            PipelineStepTelemetry.of(null, null),
            null,
            null,
            null,
            "$root",
            -1,
            Optional.of(explicitCtx),
            new BranchExecutionTracker());

        assertEquals(List.of("x"), result.collect().asList().await().indefinitely());
        assertTrue(captured.get().isPresent(), "Explicit invocationContext must be restored on deferred subscription");
        assertEquals(explicitCtx, captured.get().get());
    }

    @Test
    void defaultStepSideEffectApplyStreamPreservesPerItemRetry() {
        AtomicInteger aCalls = new AtomicInteger();
        AtomicInteger bCalls = new AtomicInteger();
        StepSideEffect<String> retryingStep = new StepSideEffect<>() {
            private final StepConfig cfg = new StepConfig().retryLimit(2).retryWait(java.time.Duration.ofMillis(1));

            @Override
            public boolean supportsStreamExecution() {
                return true;
            }

            @Override
            public Uni<String> applyOneToOne(String input) {
                if ("a".equals(input)) {
                    aCalls.incrementAndGet();
                    return Uni.createFrom().item("a");
                }
                if (bCalls.incrementAndGet() == 1) {
                    return Uni.createFrom().failure(new RuntimeException("transient failure on b"));
                }
                return Uni.createFrom().item(input);
            }

            @Override
            public StepConfig effectiveConfig() {
                return cfg;
            }

            @Override
            public void initialiseWithConfig(StepConfig config) {
            }
        };

        List<String> out = retryingStep.applyStream(Multi.createFrom().items("a", "b"))
            .collect().asList()
            .await().indefinitely();
        assertEquals(List.of("a", "b"), out);
        assertEquals(1, aCalls.get(), "Retrying item b must not replay completed item a");
        assertEquals(2, bCalls.get(), "Default applyStream must honour per-item retry policy");
    }

    @Test
    @SuppressWarnings("unchecked")
    void stepWithRecoverOnFailureUsesUnaryPathSoRejectedItemsCompleteCleanly() {
        List<String> rejected = new ArrayList<>();
        StreamAwareSideEffectStep recoveringStep = new StreamAwareSideEffectStep(
            true, OrderingRequirement.RELAXED, ThreadSafety.SAFE) {
            private final StepConfig cfg = new StepConfig()
                .retryLimit(0)
                .recoverOnFailure(true);

            @Override
            public StepConfig effectiveConfig() {
                return cfg;
            }

            @Override
            public Uni<String> applyOneToOne(String input) {
                if ("reject-first".equals(input) || "reject-last".equals(input)) {
                    return Uni.createFrom().failure(new IllegalArgumentException("bad " + input));
                }
                return Uni.createFrom().item(input);
            }

            @Override
            public Uni<String> rejectItem(String item, Throwable failure) {
                rejected.add(item);
                return Uni.createFrom().nullItem();
            }
        };

        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            -1,
            "RecoveringObserver",
            recoveringStep.getClass().getName(),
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
        PipelineStepExecutor executor = new PipelineStepExecutor();
        executor.branchingRegistry = new PipelineBranchingRegistry() {
            @Override
            public Optional<StepBranchingDescriptor> descriptorFor(Class<?> stepClass) {
                return Optional.of(descriptor);
            }
        };

        Multi<Object> result = (Multi<Object>) executor.applyStep(
            recoveringStep,
            Multi.createFrom().items("reject-first", "keep", "reject-last"),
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

        assertEquals(List.of("keep"), result.collect().asList().await().indefinitely());
        assertEquals(List.of("reject-first", "reject-last"), rejected);
        assertEquals(0, recoveringStep.streamCalls.get(),
            "Steps with recoverOnFailure=true must stay on unary path so rejectItem runs and slots stay aligned");
    }

    @Test
    void branchAwareStreamCompletesWhenStreamAdapterOmitsRejectedMiddleOrFinalItem() {
        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            -1,
            "DirectFilterObserver",
            StreamAwareSideEffectStep.class.getName(),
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
        BranchAwareStreamSideEffect<String> multi = new BranchAwareStreamSideEffect<>(
            Multi.createFrom().items("A", 1, "B", "C"),
            applicable -> applicable.select().where(item -> !"A".equals(item) && !"C".equals(item)),
            StreamAwareSideEffectStep.class,
            "DirectFilterObserver",
            descriptor,
            new BranchExecutionTracker(),
            PipelineStepTelemetry.of(null, null),
            null,
            () -> { });

        assertEquals(List.of(1, "B"), multi.collect().asList().await().indefinitely());
    }

    @Test
    @SuppressWarnings("unchecked")
    void branchAwareStreamAllowsLookaheadPastBlockedSkipUnderRequestOne() {
        StreamAwareSideEffectStep batchTwoStep = new StreamAwareSideEffectStep(
            true, OrderingRequirement.RELAXED, ThreadSafety.SAFE) {
            @Override
            public Multi<String> applyStream(Multi<String> inputs) {
                streamCalls.incrementAndGet();
                return inputs.group().intoLists().of(2)
                    .onItem().transformToMultiAndConcatenate(list -> Multi.createFrom().iterable(list));
            }
        };
        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            -1,
            "BatchTwoSkipObserver",
            batchTwoStep.getClass().getName(),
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
        PipelineStepExecutor executor = new PipelineStepExecutor();
        executor.branchingRegistry = new PipelineBranchingRegistry() {
            @Override
            public Optional<StepBranchingDescriptor> descriptorFor(Class<?> stepClass) {
                return Optional.of(descriptor);
            }
        };

        Multi<Object> result = (Multi<Object>) executor.applyStep(
            batchTwoStep,
            Multi.createFrom().items("A", Integer.valueOf(42), "B"),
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

        AssertSubscriber<Object> sub = result.subscribe().withSubscriber(AssertSubscriber.create(0));
        sub.request(1);
        assertEquals(List.of("A"), sub.getItems(),
            "Blocked skip between A and B must not deadlock batch-2 lookahead under request(1)");
        sub.request(1);
        assertEquals(List.of("A", 42), sub.getItems());
        sub.request(1);
        assertEquals(List.of("A", 42, "B"), sub.getItems());
        sub.request(1);
        sub.assertCompleted();
    }

    @Test
    void branchAwareStreamEmitsReadyCommittedItemBeforeTerminalFailure() {
        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            -1,
            "PartialFailObserver",
            StreamAwareSideEffectStep.class.getName(),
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
        RuntimeException failure = new RuntimeException("second item failed");

        BranchAwareStreamSideEffect<String> multi = new BranchAwareStreamSideEffect<>(
            Multi.createFrom().items("A", "B"),
            applicable -> Multi.createFrom().publisher(subscriber ->
                subscriber.onSubscribe(new java.util.concurrent.Flow.Subscription() {
                    private boolean delivered;

                    @Override
                    public void request(long n) {
                        if (!delivered) {
                            delivered = true;
                            // Emit committed item A and immediately signal terminal failure in the
                            // same callback turn (reproducing drain contention).
                            subscriber.onNext("A");
                            subscriber.onError(failure);
                        }
                    }

                    @Override
                    public void cancel() {
                    }
                })),
            StreamAwareSideEffectStep.class,
            "PartialFailObserver",
            descriptor,
            new BranchExecutionTracker(),
            PipelineStepTelemetry.of(null, null),
            null,
            () -> { });

        AssertSubscriber<Object> sub = multi.subscribe().withSubscriber(AssertSubscriber.create(1));
        assertEquals(List.of("A"), sub.getItems(),
            "Ready committed item must be delivered downstream before terminal failure");
        sub.assertFailedWith(RuntimeException.class, "second item failed");
    }

    @Test
    @SuppressWarnings("unchecked")
    void streamStepWithoutCacheReadBypassUsesCacheAwareRouteUnderRequireCache() {
        AtomicInteger streamCalls = new AtomicInteger();
        AtomicInteger unaryCalls = new AtomicInteger();
        StepSideEffect<String> cacheableSideEffect = new StepSideEffect<>() {
            private final StepConfig cfg = new StepConfig();

            @Override
            public boolean supportsStreamExecution() {
                return true;
            }

            @Override
            public Multi<String> applyStream(Multi<String> inputs) {
                streamCalls.incrementAndGet();
                return inputs.onItem().transform(item -> item + ":live-stream");
            }

            @Override
            public Uni<String> applyOneToOne(String input) {
                unaryCalls.incrementAndGet();
                return Uni.createFrom().item(input + ":live-unary");
            }

            @Override
            public StepConfig effectiveConfig() {
                return cfg;
            }

            @Override
            public void initialiseWithConfig(StepConfig config) {
            }
        };

        org.pipelineframework.cache.PipelineCacheReader reader = new org.pipelineframework.cache.PipelineCacheReader() {
            @Override
            public Uni<Optional<Object>> get(String key) {
                return Uni.createFrom().item(Optional.of("cached-value"));
            }

            @Override
            public Uni<Boolean> exists(String key) {
                return Uni.createFrom().item(Boolean.TRUE);
            }
        };
        org.pipelineframework.cache.CacheKeyStrategy keyStrategy = (item, context) -> Optional.of("key-" + item);
        PipelineCacheReadSupport cacheReadSupport = new PipelineCacheReadSupport(
            reader,
            List.of(keyStrategy),
            org.pipelineframework.cache.CachePolicy.REQUIRE_CACHE.name());
        org.pipelineframework.context.PipelineContext ctx =
            new org.pipelineframework.context.PipelineContext("v1", null, org.pipelineframework.cache.CachePolicy.REQUIRE_CACHE.name());

        PipelineStepExecutor executor = new PipelineStepExecutor();
        Multi<String> result = (Multi<String>) executor.applyStep(
            cacheableSideEffect,
            Multi.createFrom().items("a"),
            ParallelismPolicy.AUTO,
            64,
            PipelineStepTelemetry.of(null, null),
            cacheReadSupport,
            ctx,
            null);

        assertEquals(List.of("cached-value"), result.collect().asList().await().indefinitely());
        assertEquals(0, streamCalls.get(), "Non-bypass stream step must not skip cache reads under REQUIRE_CACHE");
        assertEquals(0, unaryCalls.get(), "Cache hit must avoid live side effect invocation");
    }

    @Test
    @SuppressWarnings("unchecked")
    void preservesExplicitInvocationContextInsideItemCallbacksWithNonNullPipelineContext() {
        List<Optional<org.pipelineframework.invocation.PipelineInvocationContext>> nonBranchItemContexts =
            new ArrayList<>();
        List<Optional<org.pipelineframework.invocation.PipelineInvocationContext>> branchItemContexts =
            new ArrayList<>();

        StreamAwareSideEffectStep nonBranchStep = new StreamAwareSideEffectStep(
            true, OrderingRequirement.RELAXED, ThreadSafety.SAFE) {
            @Override
            public Multi<String> applyStream(Multi<String> inputs) {
                streamCalls.incrementAndGet();
                return inputs.onItem().invoke(item ->
                    nonBranchItemContexts.add(org.pipelineframework.invocation.PipelineInvocationContextHolder.get()));
            }
        };
        StreamAwareSideEffectStep branchStep = new StreamAwareSideEffectStep(
            true, OrderingRequirement.RELAXED, ThreadSafety.SAFE) {
            @Override
            public Multi<String> applyStream(Multi<String> inputs) {
                streamCalls.incrementAndGet();
                return inputs.onItem().invoke(item ->
                    branchItemContexts.add(org.pipelineframework.invocation.PipelineInvocationContextHolder.get()));
            }
        };

        org.pipelineframework.context.PipelineContext pipelineCtx =
            new org.pipelineframework.context.PipelineContext("v1", null, null);
        org.pipelineframework.invocation.PipelineInvocationContext explicitCtx =
            org.pipelineframework.invocation.PipelineInvocationContext.root(7);

        // Non-branching path: ambient holder is empty, PipelineContext is non-null.
        PipelineStepExecutor plainExecutor = new PipelineStepExecutor();
        Multi<String> plainResult = (Multi<String>) plainExecutor.applyStep(
            nonBranchStep,
            Multi.createFrom().items("a", "b"),
            ParallelismPolicy.AUTO,
            64,
            PipelineStepTelemetry.of(null, null),
            null,
            pipelineCtx,
            null,
            "$root",
            -1,
            Optional.of(explicitCtx),
            new BranchExecutionTracker());
        assertEquals(List.of("a", "b"), plainResult.collect().asList().await().indefinitely());
        assertEquals(List.of(Optional.of(explicitCtx), Optional.of(explicitCtx)), nonBranchItemContexts,
            "Explicit invocationContext must remain visible inside non-branching stream item callbacks");

        // Branch-aware path: ambient holder is empty, PipelineContext is non-null.
        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            -1,
            "ItemCallbackCtxObserver",
            branchStep.getClass().getName(),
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
        PipelineStepExecutor branchExecutor = new PipelineStepExecutor();
        branchExecutor.branchingRegistry = new PipelineBranchingRegistry() {
            @Override
            public Optional<StepBranchingDescriptor> descriptorFor(Class<?> stepClass) {
                return Optional.of(descriptor);
            }
        };
        Multi<Object> branchResult = (Multi<Object>) branchExecutor.applyStep(
            branchStep,
            Multi.createFrom().items("a", "b"),
            ParallelismPolicy.AUTO,
            64,
            PipelineStepTelemetry.of(null, null),
            null,
            pipelineCtx,
            null,
            "$root",
            -1,
            Optional.of(explicitCtx),
            new BranchExecutionTracker());
        assertEquals(List.of("a", "b"), branchResult.collect().asList().await().indefinitely());
        assertEquals(List.of(Optional.of(explicitCtx), Optional.of(explicitCtx)), branchItemContexts,
            "Explicit invocationContext must remain visible inside branch-aware stream item callbacks");
    }

    @Test
    @SuppressWarnings("unchecked")
    void streamStepWithoutCacheReadBypassFailsRequireCacheWhenCacheSupportIsAbsent() {
        AtomicInteger streamCalls = new AtomicInteger();
        StepSideEffect<String> nonBypassStep = new StepSideEffect<>() {
            private final StepConfig cfg = new StepConfig();

            @Override
            public boolean supportsStreamExecution() {
                return true;
            }

            @Override
            public Multi<String> applyStream(Multi<String> inputs) {
                streamCalls.incrementAndGet();
                return inputs;
            }

            @Override
            public Uni<String> applyOneToOne(String input) {
                return Uni.createFrom().item(input);
            }

            @Override
            public StepConfig effectiveConfig() {
                return cfg;
            }

            @Override
            public void initialiseWithConfig(StepConfig config) {
            }
        };

        org.pipelineframework.context.PipelineContext ctx =
            new org.pipelineframework.context.PipelineContext(
                "v1", null, org.pipelineframework.cache.CachePolicy.REQUIRE_CACHE.name());

        PipelineStepExecutor executor = new PipelineStepExecutor();
        Multi<String> result = (Multi<String>) executor.applyStep(
            nonBypassStep,
            Multi.createFrom().items("a"),
            ParallelismPolicy.AUTO,
            64,
            PipelineStepTelemetry.of(null, null),
            null,
            ctx,
            null);

        AssertSubscriber<String> sub = result.subscribe().withSubscriber(AssertSubscriber.create(4));
        sub.assertFailedWith(org.pipelineframework.cache.CachePolicyViolation.class);
        assertEquals(0, streamCalls.get(),
            "Non-bypass stream step must enforce REQUIRE_CACHE via unary path when cacheReadSupport is null");
    }

    @Test
    void branchAwareStreamCancelsUpstreamWhenPersistedStreamCompletesEarly() {
        java.util.concurrent.atomic.AtomicBoolean upstreamCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        Multi<Object> openUpstream = Multi.createFrom().publisher(subscriber ->
            subscriber.onSubscribe(new java.util.concurrent.Flow.Subscription() {
                @Override
                public void request(long n) {
                    // Stay open without completing so early persisted completion must cancel us.
                }

                @Override
                public void cancel() {
                    upstreamCancelled.set(true);
                }
            }));

        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            -1,
            "EarlyCompleteObserver",
            StreamAwareSideEffectStep.class.getName(),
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

        BranchAwareStreamSideEffect<String> multi = new BranchAwareStreamSideEffect<>(
            openUpstream,
            // Complete immediately without cancelling applicable input.
            applicable -> Multi.createFrom().empty(),
            StreamAwareSideEffectStep.class,
            "EarlyCompleteObserver",
            descriptor,
            new BranchExecutionTracker(),
            PipelineStepTelemetry.of(null, null),
            null,
            () -> { });

        AssertSubscriber<Object> sub = multi.subscribe().withSubscriber(AssertSubscriber.create(4));
        sub.assertCompleted();
        assertTrue(upstreamCancelled.get(),
            "Early persisted-stream completion must cancel the upstream subscription");
    }
}
