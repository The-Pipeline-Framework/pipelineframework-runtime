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
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;

import io.quarkus.arc.Unremovable;
import io.quarkus.runtime.ShutdownDelayInitiatedEvent;
import io.quarkus.runtime.ShutdownEvent;
import org.jboss.logging.Logger;

/**
 * Coordinates TPF graceful shutdown across Quarkus 4's {@code quarkus.shutdown.delay-enabled}
 * pre-shutdown window and {@code quarkus.shutdown.timeout} drain phase.
 *
 * <p>On {@code preShutdown} / {@link ShutdownDelayInitiatedEvent}, this coordinator marks the node
 * as draining (flipping readiness probes DOWN), invokes registered poller/loop drain hooks so no
 * new background work is pulled, and refuses new admissions while allowing already-admitted
 * in-flight executions to complete before shutdown finishes.</p>
 */
@ApplicationScoped
@Unremovable
public class PipelineShutdownCoordinator {

    private static final Logger LOG = Logger.getLogger(PipelineShutdownCoordinator.class);
    static final Duration DEFAULT_DRAIN_TIMEOUT = Duration.ofSeconds(30);

    private final AtomicBoolean draining = new AtomicBoolean(false);
    private final AtomicLong inFlight = new AtomicLong(0);
    private final CopyOnWriteArrayList<Runnable> drainHooks = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<CompletableFuture<Boolean>> drainWaiters = new CopyOnWriteArrayList<>();
    private final ScheduledExecutorService timeoutScheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "tpf-shutdown-drain-timer");
        thread.setDaemon(true);
        return thread;
    });

    /**
     * Default constructor for CDI.
     */
    public PipelineShutdownCoordinator() {
    }

    /**
     * Handle representing an active in-flight execution tracked for graceful shutdown drain.
     */
    public interface DrainPermit extends AutoCloseable {
        @Override
        void close();
    }

    void onShutdownDelayInitiated(@Observes ShutdownDelayInitiatedEvent event) {
        beginDrain();
    }

    void onShutdown(@Observes ShutdownEvent event) {
        beginDrain();
    }

    @PreDestroy
    public void closeScheduler() {
        timeoutScheduler.shutdownNow();
    }

    /**
     * @return {@code true} once graceful shutdown draining has been initiated
     */
    public boolean isDraining() {
        return draining.get();
    }

    /**
     * @return current number of tracked in-flight executions awaiting drain
     */
    public long inFlightCount() {
        return Math.max(0L, inFlight.get());
    }

    /**
     * Attempts to admit a new unit of work if shutdown draining has not started.
     *
     * @return a {@link DrainPermit} that must be closed when the work terminates, or
     *         {@link Optional#empty()} if the runtime is draining
     */
    public Optional<DrainPermit> tryAcquire() {
        if (draining.get()) {
            return Optional.empty();
        }
        inFlight.incrementAndGet();
        if (draining.get()) {
            releaseOne();
            return Optional.empty();
        }
        return Optional.of(new SingleReleasePermit());
    }

    /**
     * Tracks an already-admitted unit of work until termination even if drain begins concurrently.
     *
     * @return a {@link DrainPermit} that must be closed on termination
     */
    public DrainPermit trackAdmitted() {
        inFlight.incrementAndGet();
        return new SingleReleasePermit();
    }

    /**
     * Registers a callback invoked once when graceful shutdown drain begins (e.g. to stop SQS/sweep pollers
     * from pulling new work while letting active items finish).
     *
     * @param hook callback to execute on drain initiation
     * @return an {@link AutoCloseable} registration handle that removes the hook when closed
     */
    public AutoCloseable registerDrainHook(Runnable hook) {
        Objects.requireNonNull(hook, "hook must not be null");
        AtomicBoolean invoked = new AtomicBoolean(false);
        Runnable once = () -> {
            if (invoked.compareAndSet(false, true)) {
                runHookSafely(hook);
            }
        };
        drainHooks.add(once);
        if (draining.get()) {
            once.run();
        }
        return () -> drainHooks.remove(once);
    }

    /**
     * Initiates graceful shutdown draining idempotently.
     */
    public void beginDrain() {
        if (!draining.compareAndSet(false, true)) {
            return;
        }
        LOG.infof("TPF graceful shutdown drain initiated (inFlight=%d).", inFlightCount());
        for (Runnable hook : drainHooks) {
            hook.run();
        }
        if (inFlightCount() == 0L) {
            completeWaiters(true);
        }
    }

    /**
     * Waits asynchronously (without blocking the calling thread) until all tracked in-flight work completes
     * or {@code timeout} expires.
     *
     * @param timeout maximum duration to wait for in-flight work to drain
     * @return a stage completing with {@code true} if all in-flight work drained cleanly, or {@code false}
     *         if {@code timeout} elapsed with work still active
     */
    public CompletionStage<Boolean> awaitDrain(Duration timeout) {
        beginDrain();
        Duration effectiveTimeout = (timeout == null || timeout.isNegative()) ? DEFAULT_DRAIN_TIMEOUT : timeout;
        if (inFlightCount() == 0L) {
            return CompletableFuture.completedFuture(Boolean.TRUE);
        }
        if (effectiveTimeout.isZero()) {
            return CompletableFuture.completedFuture(inFlightCount() == 0L);
        }
        CompletableFuture<Boolean> waiter = new CompletableFuture<>();
        drainWaiters.add(waiter);
        if (inFlightCount() == 0L) {
            drainWaiters.remove(waiter);
            waiter.complete(Boolean.TRUE);
            return waiter;
        }
        ScheduledFuture<?> timeoutTask = timeoutScheduler.schedule(() -> {
            if (drainWaiters.remove(waiter)) {
                long remaining = inFlightCount();
                if (remaining > 0L) {
                    LOG.warnf("TPF graceful shutdown drain timed out after %s with %d in-flight execution(s) remaining.",
                        effectiveTimeout, remaining);
                }
                waiter.complete(remaining == 0L);
            }
        }, effectiveTimeout.toMillis(), TimeUnit.MILLISECONDS);
        waiter.whenComplete((ignored, err) -> timeoutTask.cancel(false));
        return waiter;
    }

    private void releaseOne() {
        long remaining = inFlight.updateAndGet(current -> Math.max(0L, current - 1L));
        if (remaining == 0L && draining.get()) {
            LOG.info("TPF graceful shutdown drain completed (inFlight=0).");
            completeWaiters(true);
        }
    }

    private void completeWaiters(boolean drained) {
        for (CompletableFuture<Boolean> waiter : drainWaiters) {
            if (drainWaiters.remove(waiter)) {
                waiter.complete(drained);
            }
        }
    }

    private static void runHookSafely(Runnable hook) {
        try {
            hook.run();
        } catch (RuntimeException failure) {
            LOG.warnf(failure, "TPF graceful shutdown drain hook threw an exception.");
        }
    }

    private final class SingleReleasePermit implements DrainPermit {
        private final AtomicBoolean released = new AtomicBoolean(false);

        @Override
        public void close() {
            if (released.compareAndSet(false, true)) {
                releaseOne();
            }
        }
    }
}
