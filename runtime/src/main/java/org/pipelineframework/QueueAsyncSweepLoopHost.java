package org.pipelineframework;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;

import io.quarkus.runtime.StartupEvent;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;
import org.pipelineframework.orchestrator.OrchestratorMode;
import org.pipelineframework.orchestrator.CoordinationHost;
import org.pipelineframework.orchestrator.PipelineControlPlane;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.runtime.PipelineShutdownCoordinator;

/**
 * Compute-first lifecycle host for periodic queue-async sweeps.
 */
@ApplicationScoped
class QueueAsyncSweepLoopHost {

  private static final Logger LOG = Logger.getLogger(QueueAsyncSweepLoopHost.class);

  @Inject
  @ConfigProperty(name = "pipeline.host.read-only", defaultValue = "false")
  boolean readOnlyHost;

  @Inject
  PipelineOrchestratorConfig orchestratorConfig;

  @Inject
  PipelineControlPlane controlPlane;

  @Inject
  PipelineShutdownCoordinator shutdownCoordinator;

  private final ScheduledExecutorService sweepExecutor;
  private final LongSupplier currentTimeMillis;
  private volatile ScheduledFuture<?> sweepFuture;
  private volatile AutoCloseable drainHookRegistration;
  private volatile boolean started;

  QueueAsyncSweepLoopHost() {
    this(
        Executors.newSingleThreadScheduledExecutor(runnable -> {
          Thread thread = new Thread(runnable, "tpf-queue-sweeper");
          thread.setDaemon(true);
          return thread;
        }),
        System::currentTimeMillis);
  }

  QueueAsyncSweepLoopHost(
      ScheduledExecutorService sweepExecutor,
      LongSupplier currentTimeMillis) {
    this.sweepExecutor = sweepExecutor;
    this.currentTimeMillis = currentTimeMillis;
  }

  void onStartup(@Observes StartupEvent event) {
    start();
  }

  synchronized void start() {
    if (readOnlyHost) {
      return;
    }
    CoordinationHost host = orchestratorConfig.coordinationHost();
    if (orchestratorConfig.mode() != OrchestratorMode.QUEUE_ASYNC
        || orchestratorConfig.processLoopsDisabled()
        || (host != null && host != CoordinationHost.NATIVE)
        || started) {
      return;
    }
    controlPlane.initializeQueueMode();
    Duration interval = orchestratorConfig.sweepInterval();
    long intervalMs = Math.max(1000L, interval == null ? 30000L : interval.toMillis());
    sweepFuture = sweepExecutor.scheduleAtFixedRate(
        this::sweepOnce,
        intervalMs,
        intervalMs,
        TimeUnit.MILLISECONDS);
    started = true;
    if (shutdownCoordinator != null) {
      drainHookRegistration = shutdownCoordinator.registerDrainHook(this::stopSchedulingForDrain);
    }
    LOG.infof("Queue async periodic sweep host started with interval=%s", Duration.ofMillis(intervalMs));
  }

  synchronized void stopSchedulingForDrain() {
    started = false;
    ScheduledFuture<?> activeSweepFuture = sweepFuture;
    if (activeSweepFuture != null) {
      activeSweepFuture.cancel(false);
    }
    sweepFuture = null;
  }

  void sweepOnce() {
    PipelineShutdownCoordinator.DrainPermit permit = null;
    if (shutdownCoordinator != null) {
      var acquired = shutdownCoordinator.tryAcquire();
      if (acquired.isEmpty()) {
        return;
      }
      permit = acquired.orElseThrow();
    }
    PipelineShutdownCoordinator.DrainPermit activePermit = permit;
    try {
      controlPlane.sweepOnce(currentTimeMillis.getAsLong())
          .onTermination().invoke(() -> {
            if (activePermit != null) {
              activePermit.close();
            }
          })
          .subscribe()
          .with(
              ignored -> {
              },
              failure -> LOG.errorf(failure, "Failed sweeping due async executions"));
    } catch (RuntimeException failure) {
      if (activePermit != null) {
        activePermit.close();
      }
      LOG.errorf(failure, "Failed sweeping due async executions");
    }
  }

  @PreDestroy
  synchronized void shutdown() {
    stopSchedulingForDrain();
    AutoCloseable registration = drainHookRegistration;
    drainHookRegistration = null;
    if (registration != null) {
      try {
        registration.close();
      } catch (Exception ignored) {
        // Ignore cleanup failure during container shutdown.
      }
    }
    sweepExecutor.shutdownNow();
  }

  boolean started() {
    return started;
  }
}
