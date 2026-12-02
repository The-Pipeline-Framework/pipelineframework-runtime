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
 * {@link Mutiny.StatelessSession} (ADR-0095).
 *
 * <p>Avoids first-level persistence context accumulation and dirty checking during high-throughput
 * streaming persistence side-effects. Select explicitly via {@code persistence.provider.class} /
 * {@code -Apersistence.provider.class}.</p>
 */
@ApplicationScoped
@Unremovable
@ParallelismHint(ordering = OrderingRequirement.STRICT_ADVISED, threadSafety = ThreadSafety.SAFE)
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
