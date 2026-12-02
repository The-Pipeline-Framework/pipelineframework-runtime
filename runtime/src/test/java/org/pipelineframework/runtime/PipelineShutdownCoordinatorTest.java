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

package org.pipelineframework.runtime;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.quarkus.runtime.ShutdownDelayInitiatedEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class PipelineShutdownCoordinatorTest {

    private final PipelineShutdownCoordinator coordinator = new PipelineShutdownCoordinator();

    @AfterEach
    void tearDown() {
        coordinator.closeScheduler();
    }

    @Test
    void preShutdownMarksDrainingRunsHooksOnceAndRejectsNewAdmissions() {
        AtomicInteger hookCalls = new AtomicInteger();
        coordinator.registerDrainHook(hookCalls::incrementAndGet);

        assertFalse(coordinator.isDraining());
        var admitted = coordinator.tryAcquire();
        assertTrue(admitted.isPresent());
        assertEquals(1L, coordinator.inFlightCount());

        coordinator.onShutdownDelayInitiated(new ShutdownDelayInitiatedEvent());
        coordinator.beginDrain();

        assertTrue(coordinator.isDraining());
        assertEquals(1, hookCalls.get());
        assertTrue(coordinator.tryAcquire().isEmpty(), "New admissions must be rejected while draining");

        admitted.orElseThrow().close();
        assertEquals(0L, coordinator.inFlightCount());
    }

    @Test
    void awaitDrainHoldsUntilInFlightWorkCompletesThenReturnsTrue() throws Exception {
        var permit = coordinator.tryAcquire().orElseThrow();
        CompletableFuture<Boolean> drain = coordinator.awaitDrain(Duration.ofSeconds(5)).toCompletableFuture();

        assertTrue(coordinator.isDraining());
        assertFalse(drain.isDone(), "Drain must wait while an in-flight execution still holds a permit");

        permit.close();
        assertTrue(drain.get(2, TimeUnit.SECONDS), "Drain must complete cleanly once in-flight count reaches zero");
        assertEquals(0L, coordinator.inFlightCount());
    }

    @Test
    void awaitDrainReturnsFalseWhenTimeoutExpiresWithWorkStillInFlight() throws Exception {
        var permit = coordinator.tryAcquire().orElseThrow();
        CompletableFuture<Boolean> drain = coordinator.awaitDrain(Duration.ofMillis(75)).toCompletableFuture();

        assertFalse(drain.get(2, TimeUnit.SECONDS), "Bounded timeout must complete false when work remains stuck");
        assertEquals(1L, coordinator.inFlightCount());
        permit.close();
    }

    @Test
    void registeringHookAfterDrainBeginsExecutesImmediatelyAndUnregisterStopsCallbacks() throws Exception {
        AtomicBoolean removedHookCalled = new AtomicBoolean(false);
        AutoCloseable registration = coordinator.registerDrainHook(() -> removedHookCalled.set(true));
        registration.close();

        coordinator.beginDrain();
        assertFalse(removedHookCalled.get());

        AtomicBoolean lateHookCalled = new AtomicBoolean(false);
        coordinator.registerDrainHook(() -> lateHookCalled.set(true));
        assertTrue(lateHookCalled.get());
    }

    @Test
    void shutdownListenerCompletesNotificationsWhenArcContainerIsNotRunning() {
        PipelineShutdownListener listener = new PipelineShutdownListener();
        AtomicBoolean preShutdownDone = new AtomicBoolean(false);
        AtomicBoolean shutdownDone = new AtomicBoolean(false);

        listener.preShutdown(() -> preShutdownDone.set(true));
        listener.shutdown(() -> shutdownDone.set(true));

        assertTrue(preShutdownDone.get());
        assertTrue(shutdownDone.get());
    }
}
