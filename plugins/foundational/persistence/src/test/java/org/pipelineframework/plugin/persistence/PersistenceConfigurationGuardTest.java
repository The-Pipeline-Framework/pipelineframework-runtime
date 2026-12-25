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

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import jakarta.annotation.Priority;
import jakarta.enterprise.inject.Instance;
import jakarta.interceptor.Interceptor;

import io.quarkus.runtime.StartupEvent;
import org.junit.jupiter.api.Test;
import org.pipelineframework.annotation.ParallelismHint;
import org.pipelineframework.config.ParallelismPolicy;
import org.pipelineframework.config.PipelineConfig;
import org.pipelineframework.parallelism.OrderingRequirement;
import org.pipelineframework.parallelism.ThreadSafety;
import org.pipelineframework.persistence.PersistenceProvider;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PersistenceConfigurationGuardTest {

    @ParallelismHint(ordering = OrderingRequirement.RELAXED, threadSafety = ThreadSafety.SAFE)
    private static final class BatchCapableTestProvider implements PersistenceProvider<Object> {
        @Override
        public Class<Object> type() {
            return Object.class;
        }

        @Override
        public io.smallrye.mutiny.Uni<Object> persist(Object entity) {
            return io.smallrye.mutiny.Uni.createFrom().item(entity);
        }

        @Override
        public boolean supports(Object entity) {
            return entity != null;
        }

        @Override
        public boolean supportsBatch() {
            return true;
        }

        @Override
        public ThreadSafety threadSafety() {
            return ThreadSafety.SAFE;
        }
    }

    @Test
    void rejectsUnknownDuplicateKeyPolicyAtStartupAndRuntime() throws Exception {
        PersistenceConfig badDup = config("upsertt", Optional.empty(), true, 64, 30, Optional.empty());
        PersistenceConfigurationGuard guard = guardWith(
            badDup,
            List.of(new BatchCapableTestProvider()),
            ParallelismPolicy.AUTO);

        IllegalStateException startupFailure = assertThrows(IllegalStateException.class, guard::validateAndAdvise);
        assertTrue(startupFailure.getMessage().contains("persistence.duplicate-key"));
        assertTrue(startupFailure.getMessage().contains("upsertt"));

        assertThrows(IllegalStateException.class, () -> PersistenceDuplicateKeyPolicy.fromConfig("merge"));
    }

    @Test
    void rejectsNonPositiveBatchMaxSizeAndTimeoutAtStartup() throws Exception {
        PersistenceConfig zeroBatch = config("ignore", Optional.empty(), true, 0, 30, Optional.empty());
        PersistenceConfigurationGuard zeroBatchGuard = guardWith(
            zeroBatch,
            List.of(new BatchCapableTestProvider()),
            ParallelismPolicy.AUTO);
        IllegalStateException batchError = assertThrows(IllegalStateException.class, zeroBatchGuard::validateAndAdvise);
        assertTrue(batchError.getMessage().contains("persistence.batch.max-size"));

        PersistenceConfig zeroTimeout = config("ignore", Optional.empty(), true, 64, 0, Optional.empty());
        PersistenceConfigurationGuard zeroTimeoutGuard = guardWith(
            zeroTimeout,
            List.of(new BatchCapableTestProvider()),
            ParallelismPolicy.AUTO);
        IllegalStateException timeoutError = assertThrows(IllegalStateException.class, zeroTimeoutGuard::validateAndAdvise);
        assertTrue(timeoutError.getMessage().contains("persistence.vertx-context-timeout-seconds"));
    }

    @Test
    void rejectsUnknownOrderingAndUnmatchedProviderClassAtStartup() throws Exception {
        PersistenceConfig badOrdering = config("ignore", Optional.empty(), true, 64, 30, Optional.of("INVALID"));
        PersistenceConfigurationGuard orderingGuard = guardWith(
            badOrdering,
            List.of(new BatchCapableTestProvider()),
            ParallelismPolicy.AUTO);
        assertThrows(IllegalStateException.class, orderingGuard::validateAndAdvise);

        PersistenceConfig badProvider = config("ignore", Optional.of("com.example.MissingProvider"), true, 64, 30, Optional.empty());
        PersistenceConfigurationGuard providerGuard = guardWith(
            badProvider,
            List.of(new BatchCapableTestProvider()),
            ParallelismPolicy.AUTO);
        IllegalStateException providerError = assertThrows(IllegalStateException.class, providerGuard::validateAndAdvise);
        assertTrue(providerError.getMessage().contains("does not match any discovered provider"));

        // Even when zero providers are discovered, an explicitly configured provider class must fail with the same error.
        PersistenceConfigurationGuard emptyProvidersBadClassGuard = guardWith(
            badProvider,
            List.of(),
            ParallelismPolicy.AUTO);
        IllegalStateException emptyProvidersError = assertThrows(
            IllegalStateException.class, emptyProvidersBadClassGuard::validateAndAdvise);
        assertTrue(emptyProvidersError.getMessage().contains("does not match any discovered provider"));
        assertTrue(emptyProvidersError.getMessage().contains("Available providers: []"));

        // Empty providers with no configured provider class or invalid ordering still starts cleanly.
        PersistenceConfig cleanEmptyConfig = config("ignore", Optional.empty(), true, 64, 30, Optional.empty());
        PersistenceConfigurationGuard cleanEmptyGuard = guardWith(
            cleanEmptyConfig,
            List.of(),
            ParallelismPolicy.AUTO);
        assertTrue(cleanEmptyGuard.validateAndAdvise().isEmpty());
    }

    @Test
    void startupObserverRunsAfterPipelineConfigInitializerDefaultPriority() throws Exception {
        Method onStart = PersistenceConfigurationGuard.class.getDeclaredMethod("onStart", StartupEvent.class);
        Parameter eventParam = onStart.getParameters()[0];
        Priority priority = eventParam.getAnnotation(Priority.class);
        assertNotNull(priority, "onStart must declare @Priority so it runs after PipelineConfigInitializer");
        assertTrue(
            priority.value() > Interceptor.Priority.APPLICATION + 500,
            "Priority must be greater than CDI default observer priority (APPLICATION + 500)");
    }

    @Test
    void warnsWhenBatchingIsActiveWithDuplicateKeyFail() throws Exception {
        PersistenceConfig failBatch = config("fail", Optional.empty(), true, 64, 30, Optional.empty());
        PersistenceConfigurationGuard guard = guardWith(
            failBatch,
            List.of(new BatchCapableTestProvider()),
            ParallelismPolicy.AUTO);

        List<String> advisories = guard.validateAndAdvise();
        assertTrue(advisories.stream().anyMatch(msg ->
            msg.contains("persistence.duplicate-key=fail") && msg.contains("in-flight commit")));

        // Idempotent policy produces zero advisories.
        PersistenceConfig ignoreBatch = config("ignore", Optional.empty(), true, 64, 30, Optional.empty());
        PersistenceConfigurationGuard cleanGuard = guardWith(
            ignoreBatch,
            List.of(new BatchCapableTestProvider()),
            ParallelismPolicy.AUTO);
        assertTrue(cleanGuard.validateAndAdvise().isEmpty());
    }

    @Test
    void warnsWhenBatchingIsDisabledOnRelaxedProviderWithoutExplicitOrdering() throws Exception {
        PersistenceConfig noBatchAuto = config("ignore", Optional.empty(), false, 64, 30, Optional.empty());
        PersistenceConfigurationGuard guard = guardWith(
            noBatchAuto,
            List.of(new BatchCapableTestProvider()),
            ParallelismPolicy.AUTO);

        List<String> advisories = guard.validateAndAdvise();
        assertTrue(advisories.stream().anyMatch(msg ->
            msg.contains("OrderingRequirement.RELAXED")
                && msg.contains("pipeline.parallelism=SEQUENTIAL")
                && msg.contains("persistence.ordering=STRICT_ADVISED")
                && msg.contains("STRICT_REQUIRED")));

        // Explicit ordering override suppresses the ordering advisory.
        PersistenceConfig explicitOrdering = config("ignore", Optional.empty(), false, 64, 30, Optional.of("STRICT_ADVISED"));
        PersistenceConfigurationGuard strictGuard = guardWith(
            explicitOrdering,
            List.of(new BatchCapableTestProvider()),
            ParallelismPolicy.AUTO);
        assertTrue(strictGuard.validateAndAdvise().isEmpty());

        // SEQUENTIAL pipeline policy also suppresses the ordering advisory.
        PersistenceConfigurationGuard seqGuard = guardWith(
            noBatchAuto,
            List.of(new BatchCapableTestProvider()),
            ParallelismPolicy.SEQUENTIAL);
        assertTrue(seqGuard.validateAndAdvise().isEmpty());
    }

    @Test
    void advisesWhenBatchingIsEnabledWithNonBatchingProvider() throws Exception {
        PersistenceProvider<Object> singleItemProvider = new PersistenceProvider<>() {
            @Override
            public Class<Object> type() {
                return Object.class;
            }

            @Override
            public io.smallrye.mutiny.Uni<Object> persist(Object entity) {
                return io.smallrye.mutiny.Uni.createFrom().item(entity);
            }

            @Override
            public boolean supports(Object entity) {
                return entity != null;
            }
        };
        PersistenceConfig singleItemConfig = config("ignore", Optional.empty(), true, 64, 30, Optional.empty());
        PersistenceConfigurationGuard guard = guardWith(
            singleItemConfig,
            List.of(singleItemProvider),
            ParallelismPolicy.AUTO);

        List<String> advisories = guard.validateAndAdvise();
        assertTrue(advisories.stream().anyMatch(msg ->
            msg.contains("supportsBatch() == false") && msg.contains("single-item")));
    }

    @Test
    void readOnlyHostSkipsStartupValidationEvenWhenWritePersistenceConfigIsInvalid() throws Exception {
        PersistenceConfig invalidConfig = config("invalid-policy", Optional.of("com.example.MissingProvider"), true, 0, 0, Optional.of("INVALID"));
        PersistenceConfigurationGuard guard = guardWith(
            invalidConfig,
            List.of(),
            ParallelismPolicy.AUTO);
        guard.readOnlyHost = true;

        assertTrue(guard.validateAndAdvise().isEmpty());
    }

    @Test
    void serviceSupportsStreamExecutionFailsFastOnNonPositiveBatchMaxSize() throws Exception {
        PersistenceConfig zeroBatch = config("ignore", Optional.empty(), true, 0, 30, Optional.empty());
        PersistenceService<Object> service = new PersistenceService<>();
        service.config = zeroBatch;
        service.persistenceManager = managerWithProviders(
            List.of(new BatchCapableTestProvider()), zeroBatch);

        IllegalStateException failure = assertThrows(IllegalStateException.class, service::supportsStreamExecution);
        assertTrue(failure.getMessage().contains("persistence.batch.max-size"));
        assertTrue(failure.getMessage().contains("set to 1"));
        assertFalse(failure.getMessage().contains("persistence.batch.enabled=false"));
    }

    @SuppressWarnings("unchecked")
    private static PersistenceConfigurationGuard guardWith(
        PersistenceConfig config,
        List<PersistenceProvider<?>> providers,
        ParallelismPolicy parallelism
    ) throws Exception {
        PersistenceConfigurationGuard guard = new PersistenceConfigurationGuard();
        guard.config = config;
        guard.persistenceManager = managerWithProviders(providers, config);
        Instance<PipelineConfig> pipelineConfigInstance = mock(Instance.class);
        PipelineConfig pipelineConfig = new PipelineConfig();
        pipelineConfig.parallelism(parallelism);
        when(pipelineConfigInstance.isResolvable()).thenReturn(true);
        when(pipelineConfigInstance.get()).thenReturn(pipelineConfig);
        guard.pipelineConfig = pipelineConfigInstance;
        return guard;
    }

    @SuppressWarnings("unchecked")
    private static PersistenceManager managerWithProviders(
        List<PersistenceProvider<?>> providers,
        PersistenceConfig config
    ) throws Exception {
        Instance<PersistenceProvider<?>> instance = mock(Instance.class);
        when(instance.stream()).thenAnswer(ignored -> Stream.of(providers.toArray(PersistenceProvider[]::new)));
        PersistenceManager manager = new PersistenceManager();
        setField(manager, "providerInstance", instance);
        setField(manager, "persistenceConfig", config);
        var init = PersistenceManager.class.getDeclaredMethod("init");
        init.setAccessible(true);
        init.invoke(manager);
        return manager;
    }

    private static PersistenceConfig config(
        String duplicateKey,
        Optional<String> providerClass,
        boolean batchEnabled,
        int batchMaxSize,
        int vertxContextTimeoutSeconds,
        Optional<String> ordering
    ) {
        return new PersistenceConfig() {
            @Override
            public String duplicateKey() {
                return duplicateKey;
            }

            @Override
            public Optional<String> providerClass() {
                return providerClass;
            }

            @Override
            public int vertxContextTimeoutSeconds() {
                return vertxContextTimeoutSeconds;
            }

            @Override
            public boolean batchEnabled() {
                return batchEnabled;
            }

            @Override
            public int batchMaxSize() {
                return batchMaxSize;
            }

            @Override
            public Optional<String> ordering() {
                return ordering;
            }
        };
    }

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }
}
