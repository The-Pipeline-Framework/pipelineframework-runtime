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

package org.pipelineframework.plugin.persistence.provider;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.persistence.Entity;
import jakarta.persistence.PersistenceException;

import io.quarkus.arc.Arc;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.arc.Unremovable;
import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import org.hibernate.reactive.mutiny.Mutiny;
import org.jboss.logging.Logger;
import org.pipelineframework.annotation.ParallelismHint;
import org.pipelineframework.parallelism.OrderingRequirement;
import org.pipelineframework.parallelism.ThreadSafety;
import org.pipelineframework.persistence.PersistenceProvider;

/**
 * Opt-in stateless reactive persistence provider backed by Hibernate Reactive
 * {@link Mutiny.StatelessSession} (ADR-0095 / ADR-0099).
 *
 * <p>Avoids first-level persistence context accumulation and dirty checking during high-throughput
 * streaming persistence side-effects, and supports native single-transaction batch writes via
 * {@link Mutiny.StatelessSession#insertMultiple(List)} and
 * {@link Mutiny.StatelessSession#upsertMultiple(List)}. Select explicitly via
 * {@code persistence.provider.class} / {@code -Apersistence.provider.class}.</p>
 */
@ApplicationScoped
@Unremovable
@ParallelismHint(ordering = OrderingRequirement.RELAXED, threadSafety = ThreadSafety.SAFE)
public class StatelessReactivePersistenceProvider implements PersistenceProvider<Object> {

    private static final Logger LOG = Logger.getLogger(StatelessReactivePersistenceProvider.class);

    private final Supplier<Optional<Mutiny.SessionFactory>> sessionFactorySupplier;

    /**
     * Default CDI constructor resolving {@link Mutiny.SessionFactory} lazily from Quarkus ArC.
     */
    public StatelessReactivePersistenceProvider() {
        this(() -> {
            if (Arc.container() == null) {
                return Optional.empty();
            }
            InjectableInstance<Mutiny.SessionFactory> instance = Arc.container().select(Mutiny.SessionFactory.class);
            if (instance == null || !instance.isResolvable()) {
                return Optional.empty();
            }
            return Optional.of(instance.get());
        });
    }

    StatelessReactivePersistenceProvider(Supplier<Optional<Mutiny.SessionFactory>> sessionFactorySupplier) {
        this.sessionFactorySupplier = Objects.requireNonNull(sessionFactorySupplier, "sessionFactorySupplier");
    }

    @Override
    public Class<Object> type() {
        return Object.class;
    }

    /**
     * Inserts the entity directly inside a Hibernate Reactive stateless transaction without
     * retaining managed persistence-context state.
     *
     * @param entity the JPA entity to insert
     * @return the same entity instance after commit
     */
    @Override
    public Uni<Object> persist(Object entity) {
        if (entity == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity"));
        }
        LOG.tracef("Stateless-inserting entity of type %s", entity.getClass().getSimpleName());
        return Uni.createFrom().deferred(() -> requireSessionFactory()
                .withStatelessTransaction(session -> session.insert(entity).replaceWith(entity)))
            .onFailure()
            .transform(t -> new PersistenceException(
                "Failed to stateless-insert entity of type " + entity.getClass().getName(), t));
    }

    /**
     * Inserts a new entity when its identifier is {@code null}, or upserts an entity with an
     * assigned identifier directly inside a Hibernate Reactive stateless transaction without
     * retaining managed persistence-context state.
     *
     * @param entity the JPA entity to insert or upsert
     * @return the same entity instance after commit
     */
    @Override
    public Uni<Object> persistOrUpdate(Object entity) {
        if (entity == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity"));
        }
        LOG.tracef("Stateless-upserting entity of type %s", entity.getClass().getSimpleName());
        return Uni.createFrom().deferred(() -> requireSessionFactory()
                .withStatelessTransaction(session -> {
                    Uni<Void> write = session.getIdentifier(entity) == null
                        ? session.insert(entity)
                        : session.upsert(entity);
                    return write.replaceWith(entity);
                }))
            .onFailure()
            .transform(t -> new PersistenceException(
                "Failed to stateless-upsert entity of type " + entity.getClass().getName(), t));
    }

    @Override
    public boolean supportsBatch() {
        return true;
    }

    /**
     * Inserts a non-empty batch of entities inside a single Hibernate Reactive stateless transaction
     * via {@link Mutiny.StatelessSession#insertMultiple(List)}.
     *
     * @param entities non-null list of JPA entities to insert
     * @return an unmodifiable list containing the original entities in input order after commit
     */
    @Override
    public Uni<List<Object>> persistBatch(List<Object> entities) {
        if (entities == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity batch"));
        }
        if (entities.isEmpty()) {
            return Uni.createFrom().item(List.of());
        }
        List<Object> batch;
        try {
            batch = List.copyOf(entities);
        } catch (NullPointerException e) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a batch containing null entities", e));
        }
        LOG.tracef("Stateless-inserting batch of %d entities", batch.size());
        return Uni.createFrom().deferred(() -> requireSessionFactory()
                .withStatelessTransaction(session -> session.insertMultiple(batch).replaceWith(batch)))
            .onFailure()
            .transform(t -> new PersistenceException(
                "Failed to stateless-insert batch of " + batch.size() + " entities", t));
    }

    /**
     * Inserts entities with {@code null} identifiers and upserts entities with assigned identifiers
     * inside a single Hibernate Reactive stateless transaction.
     *
     * @param entities non-null list of JPA entities to insert or upsert
     * @return an unmodifiable list containing the original entities in input order after commit
     */
    @Override
    public Uni<List<Object>> persistOrUpdateBatch(List<Object> entities) {
        if (entities == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist or update a null entity batch"));
        }
        if (entities.isEmpty()) {
            return Uni.createFrom().item(List.of());
        }
        List<Object> batch;
        try {
            batch = List.copyOf(entities);
        } catch (NullPointerException e) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist or update a batch containing null entities", e));
        }
        LOG.tracef("Stateless-upserting batch of %d entities", batch.size());
        return Uni.createFrom().deferred(() -> requireSessionFactory()
                .withStatelessTransaction(session -> {
                    List<Object> toInsert = new ArrayList<>();
                    List<Object> toUpsert = new ArrayList<>();
                    for (Object entity : batch) {
                        if (session.getIdentifier(entity) == null) {
                            toInsert.add(entity);
                        } else {
                            toUpsert.add(entity);
                        }
                    }
                    Uni<Void> write = Uni.createFrom().voidItem();
                    if (!toInsert.isEmpty()) {
                        write = write.chain(() -> session.insertMultiple(toInsert));
                    }
                    if (!toUpsert.isEmpty()) {
                        write = write.chain(() -> session.upsertMultiple(toUpsert));
                    }
                    return write.replaceWith(batch);
                }))
            .onFailure()
            .transform(t -> new PersistenceException(
                "Failed to stateless-upsert batch of " + batch.size() + " entities", t));
    }

    @Override
    public boolean supports(Object entity) {
        return entity != null && entity.getClass().isAnnotationPresent(Entity.class);
    }

    @Override
    public ThreadSafety threadSafety() {
        return ThreadSafety.SAFE;
    }

    @Override
    public boolean supportsThreadContext() {
        Context context = Vertx.currentContext();
        return context != null && VertxContext.isDuplicatedContext(context);
    }

    private Mutiny.SessionFactory requireSessionFactory() {
        return sessionFactorySupplier.get().orElseThrow(() ->
            new IllegalStateException("No Mutiny.SessionFactory available for StatelessReactivePersistenceProvider"));
    }
}
