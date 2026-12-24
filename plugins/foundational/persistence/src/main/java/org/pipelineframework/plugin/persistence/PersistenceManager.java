/*
 * Copyright (c) 2023-2025 Mariano Barcia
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

import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import io.quarkus.arc.Unremovable;
import io.quarkus.arc.ClientProxy;
import io.smallrye.mutiny.Uni;
import org.jboss.logging.Logger;
import org.pipelineframework.annotation.ParallelismHint;
import org.pipelineframework.parallelism.OrderingRequirement;
import org.pipelineframework.parallelism.ThreadSafety;
import org.pipelineframework.persistence.PersistenceFailureKind;
import org.pipelineframework.persistence.PersistenceProvider;

/**
 * Manager for persistence operations that delegates to registered PersistenceProvider implementations.
 *
 * <p>This class handles persistence operations by identifying an appropriate provider based on the
 * type of entity and thread context, then delegating the operation to that provider.</p>
 */
@ApplicationScoped
@Unremovable
public class PersistenceManager {

    private static final Logger LOG = Logger.getLogger(PersistenceManager.class);

    private List<PersistenceProvider<?>> providers;
    private final Set<Class<?>> warnedOrderingDefaults = ConcurrentHashMap.newKeySet();
    private final Set<Class<?>> warnedThreadSafetyDefaults = ConcurrentHashMap.newKeySet();
    private volatile String cachedConfiguredProviderKey;
    private volatile PersistenceProvider<?> cachedConfiguredProvider;

    @Inject
    Instance<PersistenceProvider<?>> providerInstance;

    @Inject
    PersistenceConfig persistenceConfig;

    /**
     * Default constructor for PersistenceManager.
     */
    public PersistenceManager() {
    }

    @PostConstruct
    void init() {
        LOG.debug("PersistenceManager init() called");
        LOG.debugf("Provider instance available: %s", providerInstance != null);

        if (providerInstance != null) {
            this.providers = providerInstance.stream().toList();
            LOG.infof("Initialised %s persistence providers", providers.size());
            for (int i = 0; i < providers.size(); i++) {
                LOG.debugf("Provider %d: %s", i, providers.get(i).getClass().getName());
            }
        } else {
            LOG.warn("providerInstance is null!");
            this.providers = List.of();
        }
    }

    /**
     * Persist the given entity using a registered persistence provider that supports the entity and the current thread context.
     *
     * @param <T> the type of the entity
     * @param entity the entity to persist
     * @return the persisted entity if a suitable provider handled it, the original entity if no provider matched, or `null` if the input was `null`
     */
    public <T> Uni<T> persist(T entity) {
        if (entity == null) {
            LOG.debug("Entity is null, returning empty Uni");
            return Uni.createFrom().nullItem();
        }

        LOG.debugf("Entity to persist: %s", entity.getClass().getName());
        PersistenceProvider<?> provider = resolveProvider(entity);
        if (provider != null) {
            @SuppressWarnings("unchecked")
            PersistenceProvider<T> p = (PersistenceProvider<T>) provider;
            LOG.debugf("About to persist with provider: %s", provider.getClass().getName());
            return p.persist(entity);
        }

        LOG.warnf("No persistence provider found for %s", entity.getClass().getName());
        return Uni.createFrom().item(entity);
    }

    /**
     * Persist or update the given entity using a registered persistence provider that supports it and the current thread context.
     *
     * @param <T> the type of entity to persist or update
     * @param entity the entity to persist or update
     * @return the persisted entity if a suitable provider handled it, otherwise the original entity; if the input was null the Uni emits `null`
     */
    public <T> Uni<T> persistOrUpdate(T entity) {
        if (entity == null) {
            LOG.debug("Entity is null, returning empty Uni");
            return Uni.createFrom().nullItem();
        }

        LOG.debugf("Entity to persist or update: %s", entity.getClass().getName());
        PersistenceProvider<?> provider = resolveProvider(entity);
        if (provider != null) {
            @SuppressWarnings("unchecked")
            PersistenceProvider<T> p = (PersistenceProvider<T>) provider;
            LOG.debugf("About to persist or update with provider: %s", provider.getClass().getName());
            return p.persistOrUpdate(entity);
        }

        LOG.warnf("No persistence provider found for %s", entity.getClass().getName());
        return Uni.createFrom().item(entity);
    }

    /**
     * Persist an entity while ignoring duplicate primary-key conflicts when supported natively by the
     * resolved provider.
     *
     * @param <T> entity type
     * @param entity entity to persist
     * @return persisted entity
     */
    public <T> Uni<T> persistIgnore(T entity) {
        if (entity == null) {
            LOG.debug("Entity is null, returning empty Uni");
            return Uni.createFrom().nullItem();
        }
        PersistenceProvider<?> provider = resolveProvider(entity);
        if (provider != null) {
            @SuppressWarnings("unchecked")
            PersistenceProvider<T> p = (PersistenceProvider<T>) provider;
            return p.persistIgnore(entity);
        }
        LOG.warnf("No persistence provider found for %s", entity.getClass().getName());
        return Uni.createFrom().item(entity);
    }

    boolean hasProviders() {
        return providers != null && !providers.isEmpty();
    }

    /**
     * Reports whether the resolved provider for {@code entity} (or the configured provider) executes
     * blocking I/O and should be offloaded off reactive event-loop threads.
     *
     * @param entity sample persistence representation (may be {@code null})
     * @return {@code true} when the active provider declares {@link PersistenceProvider#isBlocking()}
     */
    boolean usesBlockingProvider(Object entity) {
        return resolveProviderForMetadata(entity, true)
            .map(PersistenceProvider::isBlocking)
            .orElse(false);
    }

    /**
     * Classifies a persistence failure using the active {@link PersistenceProvider} when available.
     *
     * @param entity sample persistence representation (may be {@code null})
     * @param failure persistence failure to classify
     * @return provider-native classification, or {@link PersistenceFailureKind#UNKNOWN}
     */
    PersistenceFailureKind classifyFailure(Object entity, Throwable failure) {
        if (failure == null) {
            return PersistenceFailureKind.UNKNOWN;
        }
        return resolveProviderForMetadata(entity, false)
            .map(resolved -> {
                PersistenceFailureKind kind = resolved.classifyFailure(failure);
                return kind != null ? kind : PersistenceFailureKind.UNKNOWN;
            })
            .orElse(PersistenceFailureKind.UNKNOWN);
    }

    private Optional<PersistenceProvider<?>> resolveProviderForMetadata(Object entity, boolean requireThreadContext) {
        if (providers == null || providers.isEmpty()) {
            return Optional.empty();
        }
        if (hasConfiguredProvider()) {
            return Optional.of(resolveConfiguredProvider(configuredProviderClass().get().trim()));
        }
        List<PersistenceProvider<?>> eligible = defaultEligibleProviders();
        if (requireThreadContext) {
            eligible = eligible.stream()
                .filter(PersistenceProvider::supportsThreadContext)
                .toList();
        }
        if (entity != null) {
            return firstSupportingProvider(eligible, entity);
        }
        return eligible.stream().findFirst();
    }

    void validateConfiguredProvider() {
        if (hasConfiguredProvider()) {
            resolveConfiguredProvider(configuredProviderClass().get().trim());
        }
    }

    /**
     * Indicates whether the active persistence provider supports native primary-key-targeted
     * duplicate-key ignore semantics.
     *
     * @return {@code true} when the active provider supports native ignore
     */
    public boolean supportsNativeIgnore() {
        if (providers == null || providers.isEmpty()) {
            return false;
        }
        if (hasConfiguredProvider()) {
            return resolveConfiguredProvider(configuredProviderClass().get().trim()).supportsNativeIgnore();
        }
        List<PersistenceProvider<?>> defaultCandidates = defaultEligibleProviders();
        return !defaultCandidates.isEmpty()
            && defaultCandidates.stream().allMatch(PersistenceProvider::supportsNativeIgnore);
    }

    /**
     * Indicates whether the active persistence provider supports native single-round-trip upsert
     * semantics.
     *
     * @return {@code true} when the active provider supports native upsert
     */
    public boolean supportsNativeUpsert() {
        if (providers == null || providers.isEmpty()) {
            return false;
        }
        if (hasConfiguredProvider()) {
            return resolveConfiguredProvider(configuredProviderClass().get().trim()).supportsNativeUpsert();
        }
        List<PersistenceProvider<?>> defaultCandidates = defaultEligibleProviders();
        return !defaultCandidates.isEmpty()
            && defaultCandidates.stream().allMatch(PersistenceProvider::supportsNativeUpsert);
    }

    /**
     * Indicates whether the active persistence provider supports native multi-entity batch persistence.
     *
     * @return {@code true} when the configured or eligible default provider declares {@code supportsBatch()}
     */
    public boolean supportsBatch() {
        if (providers == null || providers.isEmpty()) {
            return false;
        }
        if (hasConfiguredProvider()) {
            return resolveConfiguredProvider(configuredProviderClass().get().trim()).supportsBatch();
        }
        List<PersistenceProvider<?>> defaultCandidates = defaultEligibleProviders();
        return !defaultCandidates.isEmpty()
            && defaultCandidates.stream().allMatch(PersistenceProvider::supportsBatch);
    }

    /**
     * Indicates whether a single batch-capable persistence provider supports every entity in the
     * given batch (independent of the caller's current thread context, which {@link PersistenceService}
     * adapts before invoking {@link #persistBatch(List)}).
     *
     * @param entities candidate entities to persist together
     * @return {@code true} when a single provider supporting {@code supportsBatch()} handles every
     *         entity in {@code entities}
     */
    public boolean supportsBatchForAll(List<?> entities) {
        if (entities == null || entities.isEmpty() || providers == null || providers.isEmpty()) {
            return false;
        }
        if (hasConfiguredProvider()) {
            PersistenceProvider<?> provider = resolveConfiguredProvider(configuredProviderClass().get().trim());
            return provider.supportsBatch() && entities.stream().allMatch(provider::supports);
        }
        List<PersistenceProvider<?>> candidates = defaultEligibleProviders();
        Optional<PersistenceProvider<?>> first = firstSupportingProvider(candidates, entities.getFirst());
        if (first.isEmpty() || !first.get().supportsBatch()) {
            return false;
        }
        PersistenceProvider<?> expected = first.get();
        for (int i = 1; i < entities.size(); i++) {
            Optional<PersistenceProvider<?>> resolved = firstSupportingProvider(candidates, entities.get(i));
            if (resolved.isEmpty() || resolved.get() != expected) {
                return false;
            }
        }
        return true;
    }

    private static Optional<PersistenceProvider<?>> firstSupportingProvider(
        List<PersistenceProvider<?>> candidates,
        Object entity
    ) {
        for (PersistenceProvider<?> candidate : candidates) {
            if (candidate.supports(entity)) {
                return Optional.of(candidate);
            }
        }
        return Optional.empty();
    }

    /**
     * Persist a batch of entities using the resolved persistence provider when all entities are supported
     * by the same batch-capable provider, otherwise falling back sequentially per entity while
     * reporting committed prefix entities via {@link PartialBatchPersistenceException} if a later
     * entity fails.
     *
     * @param <T> entity type
     * @param entities non-null list of entities to persist
     * @return an unmodifiable list of persisted entities in input order
     */
    public <T> Uni<List<T>> persistBatch(List<T> entities) {
        if (entities == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity batch"));
        }
        if (entities.isEmpty()) {
            return Uni.createFrom().item(List.of());
        }
        List<T> batch;
        try {
            batch = List.copyOf(entities);
        } catch (NullPointerException e) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a batch containing null entities", e));
        }
        Optional<PersistenceProvider<?>> resolved = resolveBatchProvider(batch);
        if (resolved.isPresent()) {
            PersistenceProvider<?> provider = resolved.get();
            @SuppressWarnings("unchecked")
            PersistenceProvider<T> typed = (PersistenceProvider<T>) provider;
            LOG.debugf("About to persist batch of %d entities with provider: %s", batch.size(), provider.getClass().getName());
            return typed.persistBatch(batch);
        }
        return persistSequentiallyTrackingProgress(batch, false);
    }

    /**
     * Persist or update a batch of entities using the resolved persistence provider when all entities
     * are supported by the same batch-capable provider, otherwise falling back sequentially per entity
     * while reporting committed prefix entities via {@link PartialBatchPersistenceException} if a later
     * entity fails.
     *
     * @param <T> entity type
     * @param entities non-null list of entities to persist or update
     * @return an unmodifiable list of persisted/updated entities in input order
     */
    public <T> Uni<List<T>> persistOrUpdateBatch(List<T> entities) {
        if (entities == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist or update a null entity batch"));
        }
        if (entities.isEmpty()) {
            return Uni.createFrom().item(List.of());
        }
        List<T> batch;
        try {
            batch = List.copyOf(entities);
        } catch (NullPointerException e) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist or update a batch containing null entities", e));
        }
        Optional<PersistenceProvider<?>> resolved = resolveBatchProvider(batch);
        if (resolved.isPresent()) {
            PersistenceProvider<?> provider = resolved.get();
            @SuppressWarnings("unchecked")
            PersistenceProvider<T> typed = (PersistenceProvider<T>) provider;
            LOG.debugf("About to persist or update batch of %d entities with provider: %s", batch.size(), provider.getClass().getName());
            return typed.persistOrUpdateBatch(batch);
        }
        return persistSequentiallyTrackingProgress(batch, true);
    }

    /**
     * Persist a batch of entities while ignoring duplicate primary-key conflicts in a single
     * transaction when supported natively by the resolved provider.
     *
     * @param <T> entity type
     * @param entities non-null list of entities to persist
     * @return unmodifiable list of entities in input order
     */
    public <T> Uni<List<T>> persistBatchIgnore(List<T> entities) {
        if (entities == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity batch"));
        }
        if (entities.isEmpty()) {
            return Uni.createFrom().item(List.of());
        }
        List<T> batch;
        try {
            batch = List.copyOf(entities);
        } catch (NullPointerException e) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a batch containing null entities", e));
        }
        Optional<PersistenceProvider<?>> resolved = resolveBatchProvider(batch);
        if (resolved.isPresent()) {
            PersistenceProvider<?> provider = resolved.get();
            @SuppressWarnings("unchecked")
            PersistenceProvider<T> typed = (PersistenceProvider<T>) provider;
            return typed.persistBatchIgnore(batch);
        }
        return persistSequentiallyTrackingProgress(batch, false);
    }

    private <T> Uni<List<T>> persistSequentiallyTrackingProgress(List<T> batch, boolean upsert) {
        return Uni.createFrom().deferred(() -> {
            List<T> committed = new java.util.ArrayList<>(batch.size());
            return persistSequentiallyAt(batch, 0, upsert, committed);
        });
    }

    private <T> Uni<List<T>> persistSequentiallyAt(List<T> batch, int index, boolean upsert, List<T> committed) {
        if (index >= batch.size()) {
            return Uni.createFrom().item(List.copyOf(committed));
        }
        T current = batch.get(index);
        Uni<T> write = Uni.createFrom().deferred(() -> upsert ? persistOrUpdate(current) : persist(current));
        return write.onItemOrFailure().transformToUni((persisted, failure) -> {
            if (failure != null) {
                if (committed.isEmpty()) {
                    return Uni.createFrom().failure(failure);
                }
                return Uni.createFrom().failure(new PartialBatchPersistenceException(committed, index, failure));
            }
            committed.add(persisted);
            return persistSequentiallyAt(batch, index + 1, upsert, committed);
        });
    }

    private <T> Optional<PersistenceProvider<?>> resolveBatchProvider(List<T> batch) {
        PersistenceProvider<?> first = resolveProvider(batch.getFirst());
        if (first == null || !first.supportsBatch()) {
            return Optional.empty();
        }
        if (hasConfiguredProvider()) {
            for (int i = 1; i < batch.size(); i++) {
                if (!first.supports(batch.get(i))) {
                    return Optional.empty();
                }
            }
            return Optional.of(first);
        }
        for (int i = 1; i < batch.size(); i++) {
            PersistenceProvider<?> resolved = resolveProvider(batch.get(i));
            if (resolved != first) {
                return Optional.empty();
            }
        }
        return Optional.of(first);
    }

    /**
     * Determine the aggregate thread-safety requirement of the registered persistence providers.
     *
     * @return {@code SAFE} if all applicable providers report {@code SAFE}, {@code UNSAFE} otherwise
     * @throws IllegalStateException if a configured provider class is present but cannot be resolved to a matching provider
     */
    public ThreadSafety threadSafety() {
        if (providers == null || providers.isEmpty()) {
            return ThreadSafety.SAFE;
        }
        if (hasConfiguredProvider()) {
            PersistenceProvider<?> provider = resolveConfiguredProvider(configuredProviderClass().get().trim());
            warnIfThreadSafetyDefault(provider);
            return provider.threadSafety();
        }
        List<PersistenceProvider<?>> defaultCandidates = defaultEligibleProviders();
        defaultCandidates.forEach(this::warnIfThreadSafetyDefault);
        boolean allSafe = defaultCandidates.stream()
            .allMatch(provider -> provider.threadSafety() == ThreadSafety.SAFE);
        return allSafe ? ThreadSafety.SAFE : ThreadSafety.UNSAFE;
    }

    /**
         * Determine the ordering requirement to use for persistence operations.
         *
         * If a provider class is configured, the configured provider's ordering hint is used (falling back to
         * RELAXED if the provider does not declare a hint). If no configured provider is present and exactly one
         * provider is available, that provider's hint is used (falling back to RELAXED if absent). In all other
         * cases RELAXED is assumed.
         *
         * @return the ordering requirement to apply for persistence operations; one of the enum values (typically a
         *         provider-specific requirement or {@code RELAXED} when no hint is available)
         * @throws IllegalStateException if a provider class is configured but cannot be resolved to a registered provider
         */
    public OrderingRequirement orderingRequirement() {
        Optional<OrderingRequirement> configuredOverride = configuredOrderingOverride();
        if (configuredOverride.isPresent()) {
            return configuredOverride.get();
        }
        if (providers == null || providers.isEmpty()) {
            return OrderingRequirement.RELAXED;
        }
        if (hasConfiguredProvider()) {
            PersistenceProvider<?> provider = resolveConfiguredProvider(configuredProviderClass().get().trim());
            return orderingRequirementFor(provider, OrderingRequirement.RELAXED);
        }
        List<PersistenceProvider<?>> defaultCandidates = defaultEligibleProviders();
        if (defaultCandidates.size() == 1) {
            return orderingRequirementFor(defaultCandidates.get(0), OrderingRequirement.RELAXED);
        }
        return OrderingRequirement.RELAXED;
    }

    private Optional<OrderingRequirement> configuredOrderingOverride() {
        if (persistenceConfig == null || persistenceConfig.ordering() == null || persistenceConfig.ordering().isEmpty()) {
            return Optional.empty();
        }
        String raw = persistenceConfig.ordering().get().trim();
        if (raw.isEmpty()) {
            return Optional.empty();
        }
        String normalized = raw.replace('-', '_').toUpperCase(Locale.ROOT);
        try {
            return Optional.of(OrderingRequirement.valueOf(normalized));
        } catch (IllegalArgumentException failure) {
            throw new IllegalStateException(
                "Unknown persistence.ordering value '" + raw
                    + "'. Supported values are RELAXED, STRICT_ADVISED, and STRICT_REQUIRED.",
                failure);
        }
    }

    /**
     * Selects the most appropriate PersistenceProvider for the given entity and current thread context.
     *
     * If a provider is explicitly configured, validates and returns that provider; otherwise returns the
     * first registered provider that supports the entity and current thread context. Returns `null` when
     * no suitable provider is available.
     *
     * @param entity the persistence entity used to determine provider support; may not be null when callers expect a match
     * @return the matching PersistenceProvider, or `null` if none is available
     * @throws IllegalStateException if a configured provider is set but does not support the entity or the current thread context
     */
    private PersistenceProvider<?> resolveProvider(Object entity) {
        if (providers == null || providers.isEmpty()) {
            LOG.warn("No persistence providers available");
            return null;
        }
        if (hasConfiguredProvider()) {
            PersistenceProvider<?> provider = resolveConfiguredProvider(configuredProviderClass().get().trim());
            if (!provider.supports(entity)) {
                throw new IllegalStateException(
                    "Configured persistence provider " + provider.getClass().getName() +
                        " does not support entity " + entity.getClass().getName());
            }
            if (!provider.supportsThreadContext()) {
                throw new IllegalStateException(
                    "Configured persistence provider " + provider.getClass().getName() +
                        " does not support the current thread context");
            }
            return provider;
        }
        for (PersistenceProvider<?> provider : defaultEligibleProviders()) {
            if (!provider.supports(entity)) {
                continue;
            }
            if (!provider.supportsThreadContext()) {
                continue;
            }
            return provider;
        }
        return null;
    }

    private List<PersistenceProvider<?>> defaultEligibleProviders() {
        // Prefer non-blocking reactive providers over blocking providers when both are present.
        return providers.stream()
            .sorted((a, b) -> Boolean.compare(a.isBlocking(), b.isBlocking()))
            .toList();
    }

    /**
     * Resolve the configured provider class name to a registered PersistenceProvider.
     *
     * @param configuredClass the configured provider class name; may be a fully-qualified name,
     *                        a simple class name, or null/blank
     * @return the registered PersistenceProvider whose implementation class matches the configured name
     * @throws IllegalStateException if no registered provider matches the configured name; the exception
     *         message lists discovered providers and guidance for configuring a valid provider class
     */
    private PersistenceProvider<?> resolveConfiguredProvider(String configuredClass) {
        String configured = configuredClass == null ? "" : configuredClass.trim();
        PersistenceProvider<?> cached = cachedConfiguredProvider;
        if (cached != null && configured.equals(cachedConfiguredProviderKey)) {
            return cached;
        }
        synchronized (this) {
            cached = cachedConfiguredProvider;
            if (cached != null && configured.equals(cachedConfiguredProviderKey)) {
                return cached;
            }
            PersistenceProvider<?> resolved = resolveConfiguredProviderUncached(configured, configuredClass);
            cachedConfiguredProvider = resolved;
            cachedConfiguredProviderKey = configured;
            return resolved;
        }
    }

    private PersistenceProvider<?> resolveConfiguredProviderUncached(String configured, String configuredClass) {
        List<PersistenceProvider<?>> discoveredProviders = providers == null ? List.of() : providers;
        boolean simpleNameConfigured = !configured.contains(".");
        for (PersistenceProvider<?> provider : discoveredProviders) {
            Object unwrapped = provider instanceof ClientProxy
                ? ClientProxy.unwrap(provider)
                : provider;
            Class<?> providerClass = unwrapped != null ? unwrapped.getClass() : provider.getClass();
            if (providerClass.getName().equals(configured)
                || providerClass.getName().equals(configured + "_Subclass")) {
                return provider;
            }
            if (simpleNameConfigured
                && (providerClass.getSimpleName().equals(configured)
                    || providerClass.getSimpleName().equals(configured + "_Subclass"))) {
                return provider;
            }
            if (!simpleNameConfigured && isAssignableToConfigured(providerClass, configured)) {
                return provider;
            }
        }
        String available = discoveredProviders.stream()
            .map(this::providerClassName)
            .distinct()
            .sorted()
            .toList()
            .toString();
        throw new IllegalStateException("Configured persistence.provider.class='" + configuredClass
            + "' does not match any discovered provider. Available providers: " + available
            + ". Set persistence.provider.class to a discovered provider FQCN (or simple class name), "
            + "or remove the override to allow automatic provider resolution.");
    }

    /**
     * Retrieve the configured persistence provider class name if one is set.
     *
     * @return an Optional containing the configured provider class name, or empty if no provider class is configured
     */
    private Optional<String> configuredProviderClass() {
        if (persistenceConfig == null) {
            return Optional.empty();
        }
        return persistenceConfig.providerClass();
    }

    /**
     * Whether a provider class has been configured in persistence settings.
     *
     * @return true if a non-blank configured provider class is present, false otherwise.
     */
    private boolean hasConfiguredProvider() {
        Optional<String> configuredProvider = configuredProviderClass();
        return configuredProvider.isPresent() && !configuredProvider.get().isBlank();
    }

    /**
     * Get the provider's concrete class name, unwrapping CDI proxies when present.
     *
     * @param provider the PersistenceProvider instance or a CDI proxy; may be null
     * @return the fully qualified class name of the underlying provider, or the string "null" if {@code provider} is null
     */
    private String providerClassName(PersistenceProvider<?> provider) {
        if (provider == null) {
            return "null";
        }
        if (provider instanceof ClientProxy proxy) {
            Object unwrapped = ClientProxy.unwrap(proxy);
            if (unwrapped != null) {
                return unwrapped.getClass().getName();
            }
        }
        return provider.getClass().getName();
    }

    /**
     * Checks whether the given provider class is assignable to the configured class specified by name.
     *
     * Resolves the configured class name (using the thread context ClassLoader if available) and
     * returns whether the configured class is assignable from the provider class.
     *
     * @param providerClass  the provider's runtime Class to test
     * @param configuredClass  the fully qualified name of the configured class to compare against
     * @return true if the configured class can be assigned from the provider class; false if not or if the configured class name cannot be resolved
     */
    private boolean isAssignableToConfigured(Class<?> providerClass, String configuredClass) {
        try {
            ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
            Class<?> configured = contextClassLoader != null
                ? Class.forName(configuredClass, false, contextClassLoader)
                : Class.forName(configuredClass);
            return configured.isAssignableFrom(providerClass);
        } catch (ClassNotFoundException ignored) {
            return false;
        }
    }

    /**
     * Determine the ordering requirement for the given persistence provider, using the provided fallback when the provider is null or does not declare a @ParallelismHint.
     *
     * @param provider the persistence provider whose @ParallelismHint (if present) will be used
     * @param fallback the ordering to return if the provider is null or has no @ParallelismHint
     * @return the provider's ordering from its @ParallelismHint, or `fallback` if none is present or `provider` is null
     */
    private OrderingRequirement orderingRequirementFor(PersistenceProvider<?> provider,
                                                       OrderingRequirement fallback) {
        if (provider == null) {
            return fallback;
        }
        Class<?> targetClass = unwrapProviderClass(provider);
        Optional<ParallelismHint> hint = findParallelismHint(targetClass);
        if (hint.isEmpty()) {
            warnIfOrderingDefault(targetClass);
            return fallback;
        }
        return hint.get().ordering();
    }

    private static Class<?> unwrapProviderClass(PersistenceProvider<?> provider) {
        Object unwrapped = provider instanceof ClientProxy proxy
            ? ClientProxy.unwrap(proxy)
            : provider;
        return unwrapped != null ? unwrapped.getClass() : provider.getClass();
    }

    private static Optional<ParallelismHint> findParallelismHint(Class<?> type) {
        for (Class<?> current = type; current != null && current != Object.class; current = current.getSuperclass()) {
            ParallelismHint hint = current.getAnnotation(ParallelismHint.class);
            if (hint != null) {
                return Optional.of(hint);
            }
        }
        return Optional.empty();
    }

    private void warnIfOrderingDefault(Class<?> providerClass) {
        if (warnedOrderingDefaults.add(providerClass)) {
            LOG.warnf("Persistence provider %s does not declare @ParallelismHint; assuming RELAXED ordering.",
                providerClass.getName());
        }
    }

    private void warnIfThreadSafetyDefault(PersistenceProvider<?> provider) {
        Class<?> providerClass = unwrapProviderClass(provider);
        try {
            var method = providerClass.getMethod("threadSafety");
            if (method.getDeclaringClass().equals(PersistenceProvider.class)
                && warnedThreadSafetyDefaults.add(providerClass)) {
                LOG.warnf("Persistence provider %s does not override threadSafety(); assuming SAFE.",
                    providerClass.getName());
            }
        } catch (NoSuchMethodException ignored) {
            // No warning; fallback to provider implementation.
        }
    }
}