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
import java.util.Optional;

import io.quarkus.arc.Arc;
import io.quarkus.arc.ArcContainer;
import io.quarkus.arc.InstanceHandle;
import io.quarkus.runtime.shutdown.ShutdownConfig;
import io.quarkus.runtime.shutdown.ShutdownListener;
import org.jboss.logging.Logger;

/**
 * Quarkus 4 {@link ShutdownListener} bridging {@code preShutdown} and {@code shutdown} phases to
 * {@link PipelineShutdownCoordinator}.
 */
@SuppressWarnings("removal")
public final class PipelineShutdownListener implements ShutdownListener {

    private static final Logger LOG = Logger.getLogger(PipelineShutdownListener.class);

    public PipelineShutdownListener() {
    }

    @Override
    public void preShutdown(ShutdownNotification notification) {
        try {
            resolveCoordinator().ifPresent(PipelineShutdownCoordinator::beginDrain);
        } catch (RuntimeException failure) {
            LOG.warnf(failure, "Failed notifying TPF shutdown coordinator during preShutdown.");
        } finally {
            notification.done();
        }
    }

    @Override
    public void shutdown(ShutdownNotification notification) {
        Optional<PipelineShutdownCoordinator> coordinator = resolveCoordinator();
        if (coordinator.isEmpty()) {
            notification.done();
            return;
        }
        Duration timeout = resolveShutdownTimeout();
        coordinator.orElseThrow().awaitDrain(timeout).whenComplete((drained, failure) -> {
            if (failure != null) {
                LOG.warnf(failure, "TPF graceful shutdown drain wait completed with error.");
            }
            notification.done();
        });
    }

    private Optional<PipelineShutdownCoordinator> resolveCoordinator() {
        ArcContainer container = Arc.container();
        if (container == null || !container.isRunning()) {
            return Optional.empty();
        }
        InstanceHandle<PipelineShutdownCoordinator> handle = container.instance(PipelineShutdownCoordinator.class);
        return handle.isAvailable() ? Optional.ofNullable(handle.get()) : Optional.empty();
    }

    private Duration resolveShutdownTimeout() {
        ArcContainer container = Arc.container();
        if (container != null && container.isRunning()) {
            InstanceHandle<ShutdownConfig> handle = container.instance(ShutdownConfig.class);
            if (handle.isAvailable() && handle.get() != null) {
                ShutdownConfig config = handle.get();
                if (config.isTimeoutEnabled()) {
                    return config.timeout().orElse(PipelineShutdownCoordinator.DEFAULT_DRAIN_TIMEOUT);
                }
            }
        }
        return PipelineShutdownCoordinator.DEFAULT_DRAIN_TIMEOUT;
    }
}
