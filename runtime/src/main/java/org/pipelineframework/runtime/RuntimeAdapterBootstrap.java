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

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

import io.quarkus.runtime.StartupEvent;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.internal.VertxBootstrap;
import io.vertx.core.spi.VertxServiceProvider;
import io.vertx.core.spi.context.storage.ContextLocal;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.AmbiguousResolutionException;
import jakarta.enterprise.context.ContextNotActiveException;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.spi.CDI;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;
import org.pipelineframework.config.PipelineConfig;
import org.pipelineframework.config.PipelineStepConfig;
import org.pipelineframework.context.PipelineContext;
import org.pipelineframework.runtime.core.EventBusBridge;
import org.pipelineframework.runtime.core.ExecutionContextCarrier;
import org.pipelineframework.runtime.core.ReactiveRuntime;
import org.pipelineframework.runtime.core.RuntimeAdapters;
import org.pipelineframework.runtime.core.SchedulerBoundary;
import org.pipelineframework.runtime.core.TransactionBoundary;
import org.pipelineframework.runtime.core.WorkDispatcher;

/**
 * Bootstrapper that wires Quarkus runtime implementations into framework-core adapters.
 */
@ApplicationScoped
public class RuntimeAdapterBootstrap {
    /**
     * Captures the originating host context for asynchronous HTTP response delivery.
     * The supplied executor restores request thread state after returning to that context.
     * Without a host context, it remains the caller's execution policy.
     */
    public static Executor captureRequestExecutor(Executor threadContext) {
        java.util.Objects.requireNonNull(threadContext, "threadContext");
        Context requestContext = Vertx.currentContext();
        return requestContext == null ? threadContext
            : task -> requestContext.runOnContext(ignored -> threadContext.execute(task));
    }

    private static final Logger LOG = Logger.getLogger(RuntimeAdapterBootstrap.class);
    private static final String EXECUTOR_THREAD_NAME = "quarkus-virtual-thread-runtime";

    @Inject
    PipelineConfig pipelineConfig;
    @Inject
    PipelineStepConfig pipelineStepConfig;

    private final Executor virtualThreadExecutor = Executors.newThreadPerTaskExecutor(
        Thread.ofVirtual().name(EXECUTOR_THREAD_NAME, 0).factory()
    );
    private final WorkDispatcher workDispatcher = work -> CompletableFuture.completedFuture(null);

    public RuntimeAdapterBootstrap() {
    }

    void onStart(@Observes StartupEvent event) {
        RuntimeAdapters.registerBeanLookup(new QuarkusBeanLookup());
        RuntimeAdapters.registerConfigProvider(new QuarkusConfigProvider());
        RuntimeAdapters.registerExecutionContextCarrier(new QuarkusExecutionContextCarrier());
        RuntimeAdapters.registerReactiveRuntime(new QuarkusReactiveRuntime());
        RuntimeAdapters.registerSchedulerBoundary(new QuarkusSchedulerBoundary());
        RuntimeAdapters.registerTransactionBoundary(new QuarkusTransactionBoundary());
        RuntimeAdapters.registerEventBusBridge(new QuarkusEventBusBridge());
        RuntimeAdapters.registerWorkDispatcher(new QuarkusWorkDispatcher());

        // Ensure baseline values are available during startup.
        if (pipelineConfig == null) {
            LOG.warn("PipelineConfig was not injected; adapter registry still remains active.");
        }
        if (pipelineStepConfig == null) {
            LOG.warn("PipelineStepConfig was not injected; adapter registry still remains active.");
        }
    }

    @PreDestroy
    void onStop() {
        try {
            if (virtualThreadExecutor instanceof AutoCloseable closeable) {
                closeable.close();
            }
        } catch (Exception ignored) {
            LOG.debug("Failed to close virtual-thread executor cleanly.");
        } finally {
            RuntimeAdapters.resetForTests();
        }
    }

    private final class QuarkusBeanLookup implements org.pipelineframework.runtime.core.BeanLookup {
        @Override
        public <T> Optional<T> get(Class<T> beanType) {
            try {
                Instance<T> instance = CDI.current().select(beanType);
                if (instance == null || instance.isUnsatisfied() || instance.isAmbiguous()) {
                    if (instance != null && instance.isAmbiguous()) {
                        LOG.warnf("Ambiguous bean resolution for %s during adapter bootstrap.", beanType.getName());
                    }
                    return Optional.empty();
                }
                return Optional.ofNullable(instance.get());
            } catch (AmbiguousResolutionException | ContextNotActiveException | IllegalStateException ex) {
                LOG.debugf("Skipping bean lookup for %s: %s", beanType.getName(), ex.toString());
                return Optional.empty();
            }
        }
    }

    private final class QuarkusConfigProvider implements org.pipelineframework.runtime.core.ConfigProvider {
        @Override
        public <T> Optional<T> get(Class<T> configType) {
            return new QuarkusBeanLookup().get(configType);
        }
    }

    private final class QuarkusExecutionContextCarrier implements ExecutionContextCarrier {
        private static final ThreadLocal<java.util.Map<String, Object>> FALLBACK =
            ThreadLocal.withInitial(java.util.HashMap::new);
        private final Set<String> knownKeys = ConcurrentHashMap.newKeySet();

        private Optional<Object> readVertxLocal(Context context, String key) {
            if (context == null) {
                return Optional.empty();
            }
            try {
                ExecutionContextBag bag = context.getLocal(VertxContextLocalProvider.EXECUTION_CONTEXT);
                if (bag != null) {
                    return bag.get(key);
                }
            } catch (IllegalArgumentException | UnsupportedOperationException | ClassCastException ignored) {
                if (context instanceof io.vertx.core.internal.ContextInternal internal) {
                    var map = internal.getLocal(io.vertx.core.internal.ContextInternal.LOCAL_MAP);
                    return map == null ? Optional.empty() : Optional.ofNullable(map.get(key));
                }
            }
            return Optional.empty();
        }

        private boolean writeVertxLocal(Context context, String key, Object value) {
            if (context == null) {
                return false;
            }
            try {
                if (value == null) {
                    ExecutionContextBag bag = context.getLocal(VertxContextLocalProvider.EXECUTION_CONTEXT);
                    if (bag != null) {
                        bag.remove(key);
                    }
                } else {
                    ExecutionContextBag bag = context.getLocal(
                        VertxContextLocalProvider.EXECUTION_CONTEXT,
                        ExecutionContextBag::new);
                    bag.put(key, value);
                    knownKeys.add(key);
                }
                return true;
            } catch (IllegalArgumentException | UnsupportedOperationException | ClassCastException ignored) {
                if (context instanceof io.vertx.core.internal.ContextInternal internal) {
                    if (value == null) {
                        var map = internal.getLocal(io.vertx.core.internal.ContextInternal.LOCAL_MAP);
                        if (map != null) {
                            map.remove(key);
                        }
                    } else {
                        var map = internal.getLocal(
                            io.vertx.core.internal.ContextInternal.LOCAL_MAP,
                            ConcurrentHashMap::new);
                        map.put(key, value);
                        knownKeys.add(key);
                    }
                    return true;
                }
                return false;
            }
        }

        private void clearAllVertxLocals(Context context) {
            if (context == null) {
                return;
            }
            try {
                ExecutionContextBag bag = context.getLocal(VertxContextLocalProvider.EXECUTION_CONTEXT);
                if (bag != null) {
                    bag.clear();
                }
                context.removeLocal(VertxContextLocalProvider.EXECUTION_CONTEXT);
            } catch (IllegalArgumentException | UnsupportedOperationException | ClassCastException ignored) {
                if (context instanceof io.vertx.core.internal.ContextInternal internal) {
                    var map = internal.getLocal(io.vertx.core.internal.ContextInternal.LOCAL_MAP);
                    if (map != null) {
                        for (String key : knownKeys) {
                            map.remove(key);
                        }
                    }
                }
            }
        }

        @Override
        public <T> Callable<T> contextualize(Callable<T> task) {
            java.util.Objects.requireNonNull(task, "contextualized task must not be null");
            java.util.Map<String, Object> captured = new java.util.HashMap<>();
            Context context = Vertx.currentContext();
            for (String key : knownKeys) {
                Object value = readVertxLocal(context, key).orElseGet(() -> FALLBACK.get().get(key));
                if (value != null) {
                    captured.put(key, value);
                }
            }
            return () -> {
                java.util.Map<String, Object> previous = FALLBACK.get();
                FALLBACK.set(new java.util.HashMap<>(captured));
                try {
                    return task.call();
                } finally {
                    if (previous.isEmpty()) {
                        FALLBACK.remove();
                    } else {
                        FALLBACK.set(previous);
                    }
                }
            };
        }

        @Override
        public <T> T get(String key, Class<T> type) {
            if (key == null || type == null) {
                return null;
            }
            Context context = Vertx.currentContext();
            Optional<Object> stored = readVertxLocal(context, key);
            if (stored.isPresent() && type.isInstance(stored.get())) {
                return type.cast(stored.get());
            }
            java.util.Map<String, Object> fallback = FALLBACK.get();
            Object value = fallback.get(key);
            if (fallback.isEmpty()) {
                FALLBACK.remove();
            }
            if (value == null || !type.isInstance(value)) {
                return null;
            }
            return type.cast(value);
        }

        @Override
        public void put(String key, Object value) {
            if (key == null) {
                return;
            }
            Context context = Vertx.currentContext();
            if (writeVertxLocal(context, key, value)) {
                return;
            }
            if (value == null) {
                java.util.Map<String, Object> fallback = FALLBACK.get();
                fallback.remove(key);
                if (fallback.isEmpty()) {
                    FALLBACK.remove();
                }
            } else {
                FALLBACK.get().put(key, value);
                knownKeys.add(key);
            }
        }

        @Override
        public void clear(String key) {
            if (key == null) {
                return;
            }
            Context context = Vertx.currentContext();
            if (writeVertxLocal(context, key, null)) {
                return;
            }
            java.util.Map<String, Object> fallback = FALLBACK.get();
            fallback.remove(key);
            if (fallback.isEmpty()) {
                FALLBACK.remove();
            }
        }

        @Override
        public void clear() {
            Context context = Vertx.currentContext();
            clearAllVertxLocals(context);
            FALLBACK.remove();
            knownKeys.clear();
        }
    }

    private final class QuarkusReactiveRuntime implements ReactiveRuntime {
        @Override
        public <T> CompletionStage<T> executeBlocking(java.util.function.Supplier<T> supplier, boolean offloadToVirtualThread) {
            if (offloadToVirtualThread) {
                return Uni.createFrom()
                    .item(() -> {
                        try {
                            return supplier.get();
                        } catch (RuntimeException ex) {
                            throw ex;
                        } catch (Exception ex) {
                            throw new RuntimeException(ex);
                        }
                    })
                    .runSubscriptionOn(virtualThreadExecutor)
                    .subscribeAsCompletionStage();
            }
            return Uni.createFrom()
                .item(() -> {
                    try {
                        return supplier.get();
                    } catch (RuntimeException ex) {
                        throw ex;
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }
                })
                .runSubscriptionOn(io.smallrye.mutiny.infrastructure.Infrastructure.getDefaultWorkerPool())
                .subscribeAsCompletionStage();
        }
    }

    private final class QuarkusSchedulerBoundary implements SchedulerBoundary {
        @Override
        public <T> CompletionStage<T> schedule(Callable<T> task) {
            try {
                Context context = Vertx.currentContext();
                if (context == null) {
                    return CompletableFuture.supplyAsync(() -> {
                        try {
                            return task.call();
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    });
                }

                CompletableFuture<T> promise = new CompletableFuture<>();
                context.runOnContext(v -> {
                    try {
                        promise.complete(task.call());
                    } catch (Exception e) {
                        promise.completeExceptionally(e);
                    }
                });
                return promise;
            } catch (Exception e) {
                CompletableFuture<T> failed = new CompletableFuture<>();
                failed.completeExceptionally(e);
                return failed;
            }
        }
    }

    private final class QuarkusTransactionBoundary implements TransactionBoundary {
        @Override
        public <T> T executeInTransaction(Callable<T> callback) {
            try {
                return callback.call();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    private final class QuarkusEventBusBridge implements EventBusBridge {
        @Override
        public void publish(String address, Object event) {
            // Intentionally no-op for now; event bus consumers are still adapter-specific.
        }
    }

    private final class QuarkusWorkDispatcher implements WorkDispatcher {
        @Override
        public CompletionStage<Void> enqueue(Object item) {
            return workDispatcher.enqueue(item);
        }
    }

    /**
     * Vert.x 5 {@link VertxServiceProvider} registering TPF's typed {@link ContextLocal} slot
     * before Vert.x allocates context local arrays. Kept inside {@link RuntimeAdapterBootstrap}
     * so all Vert.x dependencies remain confined to the runtime adapter seam.
     */
    public static final class VertxContextLocalProvider implements VertxServiceProvider {

        public static final ContextLocal<ExecutionContextBag> EXECUTION_CONTEXT =
            ContextLocal.registerLocal(ExecutionContextBag.class, ExecutionContextBag::copy);

        public VertxContextLocalProvider() {
        }

        @Override
        public void init(VertxBootstrap bootstrap) {
            // Registration happens during class initialization when Vert.x loads service providers.
        }
    }

    /**
     * Thread-safe, duplicable bag of TPF execution context entries stored in a Vert.x 5 context.
     */
    public static final class ExecutionContextBag {
        private final ConcurrentMap<String, Object> entries;

        public ExecutionContextBag() {
            this(new ConcurrentHashMap<>());
        }

        private ExecutionContextBag(ConcurrentMap<String, Object> entries) {
            this.entries = entries;
        }

        public Optional<Object> get(String key) {
            Objects.requireNonNull(key, "key");
            return Optional.ofNullable(entries.get(key));
        }

        public void put(String key, Object value) {
            Objects.requireNonNull(key, "key");
            if (value == null) {
                entries.remove(key);
            } else {
                entries.put(key, value);
            }
        }

        public void remove(String key) {
            Objects.requireNonNull(key, "key");
            entries.remove(key);
        }

        public void clear() {
            entries.clear();
        }

        public Map<String, Object> snapshot() {
            return Map.copyOf(entries);
        }

        public ExecutionContextBag copy() {
            return new ExecutionContextBag(new ConcurrentHashMap<>(entries));
        }
    }
}
