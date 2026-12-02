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

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import org.apache.commons.lang3.time.StopWatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.pipelineframework.orchestrator.OrchestratorMode;
import org.pipelineframework.orchestrator.PipelineControlPlane;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.runtime.PipelineShutdownCoordinator;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PipelineShutdownLifecycleTest {

    private final PipelineShutdownCoordinator coordinator = new PipelineShutdownCoordinator();

    @AfterEach
    void tearDown() {
        coordinator.closeScheduler();
    }

    @Test
    void executionHooksHoldDrainUntilInFlightUniCompletesAndRejectNewRuns() throws Exception {
        ExecutionHooks hooks = new ExecutionHooks();
        hooks.shutdownCoordinator = coordinator;
        CompletableFuture<String> inFlightResult = new CompletableFuture<>();

        CompletableFuture<String> activeRun = hooks.attachUniHooks(
                Uni.createFrom().completionStage(inFlightResult),
                new StopWatch())
            .subscribeAsCompletionStage();

        assertEquals(1L, coordinator.inFlightCount());

        CompletableFuture<Boolean> drain = coordinator.awaitDrain(Duration.ofSeconds(5)).toCompletableFuture();
        assertFalse(drain.isDone(), "Drain must stay open while in-flight Uni execution is active");

        IllegalStateException rejected = assertThrows(IllegalStateException.class, () ->
            hooks.attachUniHooks(Uni.createFrom().item("late"), new StopWatch())
                .await().atMost(Duration.ofSeconds(1)));
        assertTrue(rejected.getMessage().contains("draining"));

        IllegalStateException rejectedMulti = assertThrows(IllegalStateException.class, () ->
            hooks.attachMultiHooks(Multi.createFrom().items("late"), new StopWatch())
                .collect().asList().await().atMost(Duration.ofSeconds(1)));
        assertTrue(rejectedMulti.getMessage().contains("draining"));

        inFlightResult.complete("ok");
        assertEquals("ok", activeRun.get(2, TimeUnit.SECONDS));
        assertTrue(drain.get(2, TimeUnit.SECONDS), "Drain must finish cleanly after in-flight Uni completes");
        assertEquals(0L, coordinator.inFlightCount());
    }

    @Test
    void queueAsyncSweepLoopStopsSchedulingWhenDrainInitiates() {
        PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
        when(config.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(config.processLoopsDisabled()).thenReturn(false);
        when(config.sweepInterval()).thenReturn(Duration.ofSeconds(30));

        PipelineControlPlane controlPlane = mock(PipelineControlPlane.class);
        QueueAsyncSweepLoopHost sweepHost = new QueueAsyncSweepLoopHost();
        sweepHost.orchestratorConfig = config;
        sweepHost.controlPlane = controlPlane;
        sweepHost.shutdownCoordinator = coordinator;

        try {
            sweepHost.start();
            assertTrue(sweepHost.started());

            coordinator.beginDrain();
            assertFalse(sweepHost.started(), "Periodic sweep scheduling must stop immediately on preShutdown drain");
        } finally {
            sweepHost.shutdown();
        }
    }

    @Test
    void asyncSubmissionIsRejectedOnceDraining() {
        PipelineExecutionService service = new PipelineExecutionService();
        service.shutdownCoordinator = coordinator;
        service.controlPlane = mock(PipelineControlPlane.class);

        coordinator.beginDrain();

        AtomicReference<Throwable> failure = new AtomicReference<>();
        service.executePipelineAsync("payload", "tenant-1", "idem-1", false)
            .subscribe().with(ignored -> {}, failure::set);

        assertInstanceOf(IllegalStateException.class, failure.get());
        assertTrue(failure.get().getMessage().contains("draining"));
    }
}
