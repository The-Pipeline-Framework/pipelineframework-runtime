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

package org.pipelineframework.plugin.persistence;

import java.util.ArrayList;
import java.util.List;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.interceptor.Interceptor;

import io.quarkus.arc.Unremovable;
import io.quarkus.runtime.StartupEvent;
import org.jboss.logging.Logger;
import org.pipelineframework.config.ParallelismPolicy;
import org.pipelineframework.config.PipelineConfig;
import org.pipelineframework.parallelism.OrderingRequirement;
import org.pipelineframework.persistence.sql.SqlDialects;

/**
 * Startup guardrail validating {@link PersistenceConfig} eagerly at application boot and logging
 * actionable advisories for high-risk configuration combinations.
 *
 * <p>Fail-fast checks catch silent configuration typos (unknown {@code persistence.duplicate-key},
 * {@code persistence.ordering}, or {@code persistence.provider.class}; non-positive
 * {@code persistence.batch.max-size} or {@code persistence.vertx-context-timeout-seconds}) before
 * the first live request arrives. Advisory warnings surface redrive-idempotency and ordering
 * implications without breaking valid deployments.</p>
 */
@ApplicationScoped
@Unremovable
public class PersistenceConfigurationGuard {

    private static final Logger LOG = Logger.getLogger(PersistenceConfigurationGuard.class);

    @Inject
    PersistenceConfig config;

    @Inject
    PersistenceManager persistenceManager;

    @Inject
    Instance<PipelineConfig> pipelineConfig;

    void onStart(@Observes @Priority(Interceptor.Priority.APPLICATION + 600) StartupEvent event) {
        validateAndAdvise();
    }

    /**
     * Validates persistence configuration eagerly and emits startup advisories.
     *
     * @return immutable list of emitted advisory messages
     */
    List<String> validateAndAdvise() {
        if (config == null) {
            return List.of();
        }
        PersistenceDuplicateKeyPolicy duplicateKeyPolicy =
            PersistenceDuplicateKeyPolicy.fromConfig(config.duplicateKey());
        if (config.batchMaxSize() < 1) {
            throw new IllegalStateException(
                "Invalid persistence.batch.max-size=" + config.batchMaxSize()
                    + ". Value must be >= 1 (set to 1 to disable coalescing).");
        }
        if (config.vertxContextTimeoutSeconds() < 1) {
            throw new IllegalStateException(
                "Invalid persistence.vertx-context-timeout-seconds=" + config.vertxContextTimeoutSeconds()
                    + ". Value must be >= 1.");
        }
        String configuredDialect = config.sqlDialect();
        if (configuredDialect != null && !configuredDialect.isBlank()) {
            try {
                SqlDialects.forName(configuredDialect);
            } catch (IllegalArgumentException failure) {
                throw new IllegalStateException(failure.getMessage(), failure);
            }
        }
        if (persistenceManager == null) {
            return List.of();
        }

        // Eagerly validate persistence.ordering and persistence.provider.class (even when no providers are discovered).
        OrderingRequirement effectiveOrdering = persistenceManager.orderingRequirement();
        persistenceManager.validateConfiguredProvider();
        persistenceManager.threadSafety();

        if (!persistenceManager.hasProviders()) {
            return List.of();
        }

        List<String> advisories = new ArrayList<>();
        boolean batchConfigured = config.batchEnabled() && config.batchMaxSize() > 1;
        boolean providerSupportsBatch = persistenceManager.supportsBatch();

        if (batchConfigured && providerSupportsBatch && duplicateKeyPolicy == PersistenceDuplicateKeyPolicy.FAIL) {
            String message = String.format(
                "Persistence batching is active (persistence.batch.max-size=%d) with persistence.duplicate-key=fail. "
                    + "If the process crashes during an in-flight commit or before downstream emission, redrive will "
                    + "fail on already-committed rows; use persistence.duplicate-key=ignore or upsert with "
                    + "deterministic entity IDs for idempotent recovery.",
                config.batchMaxSize());
            LOG.warn(message);
            advisories.add(message);
        }

        boolean explicitOrdering = config.ordering() != null
            && config.ordering().isPresent()
            && !config.ordering().get().isBlank();
        boolean sequentialPipeline = pipelineConfig != null
            && pipelineConfig.isResolvable()
            && pipelineConfig.get().parallelism() == ParallelismPolicy.SEQUENTIAL;

        if (!batchConfigured
            && !explicitOrdering
            && !sequentialPipeline
            && effectiveOrdering == OrderingRequirement.RELAXED) {
            String message =
                "Persistence batching is disabled while the active provider declares OrderingRequirement.RELAXED "
                    + "with no explicit persistence.ordering override. Single-row writes may execute concurrently out "
                    + "of arrival order under pipeline.parallelism=AUTO or PARALLEL; set "
                    + "pipeline.parallelism=SEQUENTIAL if same-key write order matters "
                    + "(persistence.ordering=STRICT_ADVISED keeps AUTO sequential but is overridden under PARALLEL, "
                    + "while STRICT_REQUIRED requires pipeline.parallelism=SEQUENTIAL and fails under AUTO or PARALLEL).";
            LOG.warn(message);
            advisories.add(message);
        }

        if (batchConfigured && !providerSupportsBatch) {
            String message = String.format(
                "persistence.batch.enabled=true (persistence.batch.max-size=%d), but the active persistence provider "
                    + "does not support native batching (supportsBatch() == false); executing single-item transactions.",
                config.batchMaxSize());
            LOG.info(message);
            advisories.add(message);
        }

        return List.copyOf(advisories);
    }
}
