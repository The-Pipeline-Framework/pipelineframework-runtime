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

package org.pipelineframework.health;

import org.eclipse.microprofile.health.HealthCheckResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.pipelineframework.PipelineExecutionService;
import org.pipelineframework.runtime.PipelineShutdownCoordinator;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PipelineReadinessCheckShutdownTest {

    private final PipelineShutdownCoordinator coordinator = new PipelineShutdownCoordinator();

    @AfterEach
    void tearDown() {
        coordinator.closeScheduler();
    }

    @Test
    void readinessFlipsDownImmediatelyWhenGracefulShutdownDrainBegins() {
        PipelineExecutionService executionService = mock(PipelineExecutionService.class);
        when(executionService.getStartupHealthState()).thenReturn(PipelineExecutionService.StartupHealthState.HEALTHY);

        PipelineReadinessCheck check = new PipelineReadinessCheck();
        check.pipelineExecutionService = executionService;
        check.shutdownCoordinator = coordinator;

        HealthCheckResponse healthy = check.call();
        assertEquals(HealthCheckResponse.Status.UP, healthy.getStatus());

        var permit = coordinator.tryAcquire().orElseThrow();
        coordinator.beginDrain();

        HealthCheckResponse draining = check.call();
        assertEquals(HealthCheckResponse.Status.DOWN, draining.getStatus());
        assertEquals("DRAINING", draining.getData().orElseThrow().get("state"));
        assertEquals(Boolean.TRUE, draining.getData().orElseThrow().get("draining"));
        assertEquals(1L, draining.getData().orElseThrow().get("inFlight"));
        permit.close();
    }
}
