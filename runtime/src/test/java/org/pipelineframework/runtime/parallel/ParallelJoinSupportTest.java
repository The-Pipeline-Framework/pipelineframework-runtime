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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.context.Context;
import io.smallrye.mutiny.Uni;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.pipelineframework.awaitable.AwaitExecutionContext;
import org.pipelineframework.awaitable.AwaitExecutionContextHolder;
import org.pipelineframework.cache.CacheStatus;
import org.pipelineframework.config.pipeline.PipelineYamlJpaQuery;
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
import org.pipelineframework.query.FrameworkQueryConnector;
import org.pipelineframework.query.InMemoryQueryCaptureStore;
import org.pipelineframework.query.QueryRequest;
import org.pipelineframework.query.QueryStepDescriptor;
import org.pipelineframework.query.QueryStepSupport;
import org.pipelineframework.telemetry.PipelineRunContext;
import org.pipelineframework.telemetry.PipelineRunContextHolder;

/**
 * Runtime verification for OB-6 (concurrency, all 8 context holders propagation, zero thread-local
 * leaks, and per-arm Query capture isolation) and OB-7 (partial failure barrier + retry replay
 * without re-executing already-captured arms) from ADR-0098.
 */
class ParallelJoinSupportTest {

    @AfterEach
    void clearAllHolders() {
        PipelineContextHolder.clear();
        PipelineRunContextHolder.clear();
        PipelineExecutionContextHolder.clear();
        PipelineInvocationContextHolder.clear();
        AwaitExecutionContextHolder.clear();
        TransitionDispatchScopeHolder.clear();
        TransportDispatchMetadataHolder.clear();
        PipelineCacheStatusHolder.clear();
        ParallelArmScopeHolder.clear();
    }

    @Test
    void ob6RunsArmsConcurrentlyPropagatesAllHoldersAndLeavesZeroThreadLocalLeak() {
        PipelineContext pipelineCtx = new PipelineContext("v1", "prefer-cache", "replay");
        PipelineRunContext runCtx = new PipelineRunContext(
            "run-ob6", Context.current(), null, 1L, Instant.EPOCH, Attributes.empty(), false,
            new AtomicLong(), new AtomicLong(), new LongAdder(), new LongAdder(),
            new LongAdder(), new LongAdder(), null, null, new AtomicBoolean());
        PipelineExecutionContext execCtx = new PipelineExecutionContext("tenant-ob6", "exec-ob6", 4);
        PipelineInvocationContext invCtx = PipelineInvocationContext.root(5);
        AwaitExecutionContext awaitCtx = new AwaitExecutionContext("tenant-ob6", "exec-ob6", 4);
        TransitionDispatchScope dispatchScope = new TransitionDispatchScope("tenant-ob6", "exec-ob6", 2L, 1, "tk-1");
        TransportDispatchMetadata transportMeta = new TransportDispatchMetadata(
            "corr-1", "exec-ob6", "idem-1", 0, 999999L, 123456L, "parent-1");
        CacheStatus cacheStatus = CacheStatus.HIT;

        PipelineContextHolder.set(pipelineCtx);
        PipelineRunContextHolder.set(runCtx);
        PipelineExecutionContextHolder.set(execCtx);
        PipelineInvocationContextHolder.set(invCtx);
        AwaitExecutionContextHolder.set(awaitCtx);
        TransitionDispatchScopeHolder.set(dispatchScope);
        TransportDispatchMetadataHolder.set(transportMeta);
        PipelineCacheStatusHolder.set(cacheStatus);

        // Barrier latch proves all 3 arms genuinely overlap concurrently on worker threads.
        CountDownLatch allStarted = new CountDownLatch(3);
        Set<String> observedWorkerThreads = ConcurrentHashMap.newKeySet();
        Map<String, String> observedScopes = new ConcurrentHashMap<>();

        List<ParallelJoinSupport.ParallelArm<String, String>> arms = List.of(
            armCheckingContext("spec", allStarted, observedWorkerThreads, observedScopes,
                pipelineCtx, runCtx, execCtx, invCtx, awaitCtx, dispatchScope, transportMeta, cacheStatus),
            armCheckingContext("branch", allStarted, observedWorkerThreads, observedScopes,
                pipelineCtx, runCtx, execCtx, invCtx, awaitCtx, dispatchScope, transportMeta, cacheStatus),
            armCheckingContext("pr", allStarted, observedWorkerThreads, observedScopes,
                pipelineCtx, runCtx, execCtx, invCtx, awaitCtx, dispatchScope, transportMeta, cacheStatus));

        Map<String, Object> joined = ParallelJoinSupport.combineAll(
            "fetch-context",
            "feat-123",
            arms,
            results -> {
                // Combiner runs under restored parent context (empty arm scope, intact parent holders).
                assertEquals(Optional.empty(), ParallelArmScopeHolder.get());
                assertEquals(Optional.of(execCtx), PipelineExecutionContextHolder.get());
                assertEquals(Optional.of(dispatchScope), TransitionDispatchScopeHolder.get());
                return results;
            }).await().atMost(Duration.ofSeconds(5));

        assertEquals(Map.of(
            "spec", "feat-123:fetch-context.par.spec",
            "branch", "feat-123:fetch-context.par.branch",
            "pr", "feat-123:fetch-context.par.pr"), joined);
        assertEquals(Map.of(
            "spec", "fetch-context.par.spec",
            "branch", "fetch-context.par.branch",
            "pr", "fetch-context.par.pr"), observedScopes);
        assertTrue(observedWorkerThreads.size() >= 2, "Expected concurrent execution across multiple worker threads");

        // Caller thread holders remain intact and unpolluted by child arm scopes.
        assertEquals(Optional.empty(), ParallelArmScopeHolder.get());
        assertEquals(pipelineCtx, PipelineContextHolder.get());
        assertEquals(Optional.of(runCtx), PipelineRunContextHolder.get());
        assertEquals(Optional.of(execCtx), PipelineExecutionContextHolder.get());
        assertEquals(Optional.of(invCtx), PipelineInvocationContextHolder.get());
        assertEquals(awaitCtx, AwaitExecutionContextHolder.get());
        assertEquals(Optional.of(dispatchScope), TransitionDispatchScopeHolder.get());
        assertEquals(transportMeta, TransportDispatchMetadataHolder.get());
        assertEquals(cacheStatus, PipelineCacheStatusHolder.get());

        // Failure case also leaves zero stale ThreadLocals on caller or worker threads.
        RuntimeException failure = assertThrows(RuntimeException.class, () ->
            ParallelJoinSupport.combineAll(
                "failing-par",
                "x",
                List.of(
                    new ParallelJoinSupport.ParallelArm<>("ok", v -> Uni.createFrom().item("ok")),
                    new ParallelJoinSupport.ParallelArm<>("boom", v -> {
                        throw new IllegalStateException("arm exploded");
                    })),
                results -> results).await().atMost(Duration.ofSeconds(5)));
        assertTrue(failure.getMessage().contains("arm exploded"));
        assertEquals(Optional.empty(), ParallelArmScopeHolder.get());
        assertEquals(Optional.of(execCtx), PipelineExecutionContextHolder.get());
    }

    @Test
    void ob6IsolatesIdenticalQueryIdsPerArmAndReplaysWithZeroProviderCalls() {
        ScopedConnector connector = new ScopedConnector();
        InMemoryQueryCaptureStore captureStore = new InMemoryQueryCaptureStore();
        QueryStepSupport querySupport = new QueryStepSupport(List.of(connector), List.of(captureStore));
        QueryStepDescriptor sharedDescriptor = queryDescriptor("shared-github-read");

        PipelineExecutionContextHolder.set(new PipelineExecutionContext("tenant-1", "exec-iso-1", 3));
        Lookup sharedInput = new Lookup("repo-1");

        List<ParallelJoinSupport.ParallelArm<Lookup, QuerySnap>> arms = List.of(
            new ParallelJoinSupport.ParallelArm<>("spec",
                in -> querySupport.queryOneToOne(sharedDescriptor, in, QuerySnap.class)),
            new ParallelJoinSupport.ParallelArm<>("branch",
                in -> querySupport.queryOneToOne(sharedDescriptor, in, QuerySnap.class)));

        Map<String, Object> firstRun = ParallelJoinSupport.combineAll("fetch-github", sharedInput, arms, r -> r)
            .await().atMost(Duration.ofSeconds(5));

        QuerySnap firstSpec = (QuerySnap) firstRun.get("spec");
        QuerySnap firstBranch = (QuerySnap) firstRun.get("branch");
        assertNotNull(firstSpec);
        assertNotNull(firstBranch);
        assertEquals("fetch-github.par.spec", firstSpec.scope());
        assertEquals("fetch-github.par.branch", firstBranch.scope());
        assertNotEquals(firstSpec.callNumber(), firstBranch.callNumber());
        assertEquals(2, connector.totalCalls.get(), "Both arms must execute live once under distinct capture keys");

        // Replay under identical execution context: 0 live provider invocations!
        Map<String, Object> replayRun = ParallelJoinSupport.combineAll("fetch-github", sharedInput, arms, r -> r)
            .await().atMost(Duration.ofSeconds(5));
        assertEquals(firstSpec, replayRun.get("spec"));
        assertEquals(firstBranch, replayRun.get("branch"));
        assertEquals(2, connector.totalCalls.get(), "Replay must invoke provider 0 additional times");
    }

    @Test
    void ob7PartialArmFailureReplaysCompletedArmOnRetryWithoutReinvokingProvider() {
        AtomicInteger arm1Calls = new AtomicInteger();
        AtomicInteger arm2Calls = new AtomicInteger();
        AtomicBoolean failArm2 = new AtomicBoolean(true);

        FrameworkQueryConnector multiConnector = new FrameworkQueryConnector() {
            @Override
            public String connectorName() {
                return "jpa";
            }

            @Override
            public <O> CompletionStage<O> queryOne(QueryRequest<?> request, Class<O> outputType) {
                String scope = ParallelArmScopeHolder.get().orElse("none");
                Lookup input = (Lookup) request.input();
                if ("load-context.par.spec".equals(scope)) {
                    int n = arm1Calls.incrementAndGet();
                    return CompletableFuture.completedFuture(outputType.cast(new QuerySnap(input.id(), scope, n)));
                }
                int n = arm2Calls.incrementAndGet();
                if (failArm2.get()) {
                    return CompletableFuture.failedFuture(new IllegalStateException("transient branch timeout"));
                }
                return CompletableFuture.completedFuture(outputType.cast(new QuerySnap(input.id(), scope, n)));
            }
        };

        InMemoryQueryCaptureStore captureStore = new InMemoryQueryCaptureStore();
        QueryStepSupport querySupport = new QueryStepSupport(List.of(multiConnector), List.of(captureStore));
        QueryStepDescriptor specQuery = queryDescriptor("read-spec");
        QueryStepDescriptor branchQuery = queryDescriptor("read-branch");
        PipelineExecutionContextHolder.set(new PipelineExecutionContext("tenant-ob7", "exec-ob7", 5));

        CompletableFuture<Void> arm1Captured = new CompletableFuture<>();
        List<ParallelJoinSupport.ParallelArm<Lookup, QuerySnap>> arms = List.of(
            new ParallelJoinSupport.ParallelArm<>("spec", in ->
                querySupport.queryOneToOne(specQuery, in, QuerySnap.class)
                    .invoke(ignored -> arm1Captured.complete(null))),
            new ParallelJoinSupport.ParallelArm<>("branch", in -> {
                if (failArm2.get()) {
                    // Wait non-blockingly until arm1 returns its captured result, then restore arm2's scope
                    // before triggering the arm2 failure so cancellation cannot race arm1's capture commit.
                    ParallelJoinSupport.RuntimeContextSnapshot arm2Snapshot =
                        ParallelJoinSupport.RuntimeContextSnapshot.capture();
                    return Uni.createFrom().completionStage(arm1Captured)
                        .onItem().transformToUni(ignored -> Uni.createFrom().emitter(emitter -> {
                            ParallelJoinSupport.RuntimeContextSnapshot previous = arm2Snapshot.install();
                            try {
                                querySupport.queryOneToOne(branchQuery, in, QuerySnap.class)
                                    .subscribe().with(emitter::complete, emitter::fail);
                            } finally {
                                previous.restore();
                            }
                        }));
                }
                return querySupport.queryOneToOne(branchQuery, in, QuerySnap.class);
            }));

        // Attempt 1: arm1 captures, arm2 fails -> barrier fails
        IllegalStateException attempt1Failure = assertThrows(IllegalStateException.class, () ->
            ParallelJoinSupport.combineAll("load-context", new Lookup("feat-9"), arms, r -> r)
                .await().atMost(Duration.ofSeconds(5)));
        assertTrue(attempt1Failure.getMessage().contains("transient branch timeout"));
        assertEquals(1, arm1Calls.get(), "Arm 1 executed and captured once on attempt 1");
        assertEquals(1, arm2Calls.get(), "Arm 2 failed once on attempt 1");

        // Attempt 2 (retry): arm1 MUST replay from QueryCaptureStore (0 new provider calls), arm2 succeeds live
        failArm2.set(false);
        Map<String, Object> attempt2 = ParallelJoinSupport.combineAll("load-context", new Lookup("feat-9"), arms, r -> r)
            .await().atMost(Duration.ofSeconds(5));
        assertEquals(new QuerySnap("feat-9", "load-context.par.spec", 1), attempt2.get("spec"));
        assertEquals(new QuerySnap("feat-9", "load-context.par.branch", 2), attempt2.get("branch"));
        assertEquals(1, arm1Calls.get(), "Arm 1 must NOT re-invoke live provider on retry");
        assertEquals(2, arm2Calls.get(), "Arm 2 invoked live provider on retry and succeeded");

        // Attempt 3 (full replay): neither arm calls the provider again
        Map<String, Object> attempt3 = ParallelJoinSupport.combineAll("load-context", new Lookup("feat-9"), arms, r -> r)
            .await().atMost(Duration.ofSeconds(5));
        assertEquals(attempt2, attempt3);
        assertEquals(1, arm1Calls.get());
        assertEquals(2, arm2Calls.get());
    }

    @Test
    void rejectsDelimiterContainingStepIdsAndArmNamesToPreventNestedScopeCollisions() {
        assertThrows(IllegalArgumentException.class,
            () -> new ParallelJoinSupport.ParallelArm<String, String>("left.inner.par.out", v -> Uni.createFrom().item(v)));
        assertThrows(IllegalArgumentException.class,
            () -> new ParallelJoinSupport.ParallelArm<String, String>("arm:colon", v -> Uni.createFrom().item(v)));

        List<ParallelJoinSupport.ParallelArm<String, String>> validArms = List.of(
            new ParallelJoinSupport.ParallelArm<>("left", v -> Uni.createFrom().item(v + "-L")),
            new ParallelJoinSupport.ParallelArm<>("right", v -> Uni.createFrom().item(v + "-R")));
        assertThrows(IllegalArgumentException.class,
            () -> ParallelJoinSupport.combineAll("outer.par.fake", "in", validArms, r -> r));
        assertThrows(IllegalArgumentException.class,
            () -> ParallelJoinSupport.combineAll("outer:colon", "in", validArms, r -> r));

        // Nested valid joins produce uniquely decodable scope paths.
        Map<String, Object> nestedResult = ParallelJoinSupport.combineAll("join", "in", List.of(
            new ParallelJoinSupport.ParallelArm<>("left", v ->
                ParallelJoinSupport.combineAll("inner", v, List.of(
                    new ParallelJoinSupport.ParallelArm<>("out", x ->
                        Uni.createFrom().item(ParallelArmScopeHolder.get().orElse("missing"))),
                    new ParallelJoinSupport.ParallelArm<>("other", x ->
                        Uni.createFrom().item(ParallelArmScopeHolder.get().orElse("missing")))),
                    r -> r.get("out"))),
            new ParallelJoinSupport.ParallelArm<>("right", v ->
                Uni.createFrom().item(ParallelArmScopeHolder.get().orElse("missing")))),
            r -> r).await().atMost(Duration.ofSeconds(5));
        assertEquals("join.par.left.inner.par.out", nestedResult.get("left"));
        assertEquals("join.par.right", nestedResult.get("right"));
    }

    private static ParallelJoinSupport.ParallelArm<String, String> armCheckingContext(
        String name,
        CountDownLatch allStarted,
        Set<String> workerThreads,
        Map<String, String> observedScopes,
        PipelineContext expectedPipeline,
        PipelineRunContext expectedRun,
        PipelineExecutionContext expectedExec,
        PipelineInvocationContext expectedInv,
        AwaitExecutionContext expectedAwait,
        TransitionDispatchScope expectedDispatch,
        TransportDispatchMetadata expectedTransport,
        CacheStatus expectedCache
    ) {
        return new ParallelJoinSupport.ParallelArm<>(name, input -> Uni.createFrom().deferred(() -> {
            assertEquals(expectedPipeline, PipelineContextHolder.get());
            assertEquals(Optional.of(expectedRun), PipelineRunContextHolder.get());
            assertEquals(Optional.of(expectedExec), PipelineExecutionContextHolder.get());
            assertEquals(Optional.of(expectedInv), PipelineInvocationContextHolder.get());
            assertEquals(expectedAwait, AwaitExecutionContextHolder.get());
            assertEquals(Optional.of(expectedDispatch), TransitionDispatchScopeHolder.get());
            assertEquals(expectedTransport, TransportDispatchMetadataHolder.get());
            assertEquals(expectedCache, PipelineCacheStatusHolder.get());

            String scope = ParallelArmScopeHolder.get().orElseThrow();
            observedScopes.put(name, scope);
            workerThreads.add(Thread.currentThread().getName());
            allStarted.countDown();
            try {
                assertTrue(allStarted.await(3, TimeUnit.SECONDS),
                    "All 3 parallel arms must overlap concurrently before returning");
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(ex);
            }
            return Uni.createFrom().item(input + ":" + scope);
        }));
    }

    private static QueryStepDescriptor queryDescriptor(String queryId) {
        return new QueryStepDescriptor(
            queryId + "-step",
            queryId,
            "jpa",
            "v1",
            Lookup.class.getName(),
            QuerySnap.class.getName(),
            "ONE_TO_ONE",
            List.of("id"),
            new PipelineYamlJpaQuery(
                "org.example.Entity",
                Map.of("id", "input.id"),
                Map.of("id", "id"),
                "single"));
    }

    private static final class ScopedConnector implements FrameworkQueryConnector {
        private final AtomicInteger totalCalls = new AtomicInteger();

        @Override
        public String connectorName() {
            return "jpa";
        }

        @Override
        public <O> CompletionStage<O> queryOne(QueryRequest<?> request, Class<O> outputType) {
            int n = totalCalls.incrementAndGet();
            Lookup in = (Lookup) request.input();
            String scope = ParallelArmScopeHolder.get().orElse("unscoped");
            return CompletableFuture.completedFuture(outputType.cast(new QuerySnap(in.id(), scope, n)));
        }
    }

    record Lookup(String id) {
    }

    record QuerySnap(String id, String scope, int callNumber) {
    }
}
