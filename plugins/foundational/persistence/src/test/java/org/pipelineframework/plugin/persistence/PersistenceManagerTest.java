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

import java.lang.reflect.Field;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import jakarta.enterprise.inject.Instance;
import jakarta.persistence.Entity;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.UniAssertSubscriber;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.pipelineframework.persistence.PersistenceProvider;
import org.pipelineframework.plugin.persistence.provider.StatelessReactivePersistenceProvider;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PersistenceManagerTest {

    @Mock
    Instance<PersistenceProvider<?>> mockProviderInstance;

    @Mock
    PersistenceProvider<?> mockProvider;

    private PersistenceManager persistenceManager;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        persistenceManager = new PersistenceManager();

        // Set up providerInstance mock
        when(mockProviderInstance.isUnsatisfied()).thenReturn(false);
        when(mockProviderInstance.stream()).thenReturn(Stream.of(mockProvider));

        // Inject it into the PersistenceManager
        try {
            Field field = PersistenceManager.class.getDeclaredField("providerInstance");
            field.setAccessible(true);
            field.set(persistenceManager, mockProviderInstance);
        } catch (Exception e) {
            fail("Failed to inject mock providerInstance: " + e.getMessage());
        }
    }

    @Test
    void persist_WithNullEntity_ShouldReturnSameEntity() {
        Object entity = null;

        Uni<Object> resultUni = persistenceManager.persist(entity);

        UniAssertSubscriber<Object> subscriber = resultUni.subscribe().withSubscriber(UniAssertSubscriber.create());
        subscriber.awaitItem();

        assertNull(subscriber.getItem());
    }

    @Test
    void persist_WithNoProviders_ShouldReturnSameEntity() {
        Object entity = new Object();
        // Reset the mock to return no providers
        when(mockProviderInstance.isUnsatisfied()).thenReturn(true);
        when(mockProviderInstance.stream()).thenReturn(java.util.stream.Stream.empty());

        // Re-initialize the provider list in the PersistenceManager
        reinitializeProviders();

        Uni<Object> resultUni = persistenceManager.persist(entity);

        UniAssertSubscriber<Object> subscriber = resultUni.subscribe().withSubscriber(UniAssertSubscriber.create());
        subscriber.awaitItem();

        assertSame(entity, subscriber.getItem());
    }

    @Test
    void persist_WithSupportedProvider_ShouldUseProvider() {
        TestEntity entity = new TestEntity();

        StatelessReactivePersistenceProvider statelessMockProvider = mock(StatelessReactivePersistenceProvider.class);
        when(statelessMockProvider.supports(entity)).thenReturn(true);
        when(statelessMockProvider.supportsThreadContext())
                .thenReturn(true);
        when(statelessMockProvider.persist(entity)).thenReturn(Uni.createFrom().item(entity));
        when(statelessMockProvider.type()).thenReturn(Object.class);

        // Set up the mock instance to use our specific default provider
        when(mockProviderInstance.isUnsatisfied()).thenReturn(false);
        when(mockProviderInstance.stream()).thenReturn(java.util.stream.Stream.of(statelessMockProvider));

        // Re-initialize the provider list in the PersistenceManager
        reinitializeProviders();

        Uni<Object> resultUni = persistenceManager.persist(entity);

        UniAssertSubscriber<Object> subscriber = resultUni.subscribe().withSubscriber(UniAssertSubscriber.create());
        subscriber.awaitItem();

        assertSame(entity, subscriber.getItem());
        verify(statelessMockProvider).supports(entity);
        verify(statelessMockProvider).supportsThreadContext();
        verify(statelessMockProvider).persist(entity);
    }

    @Test
    void persist_WithUnsupportedProvider_ShouldReturnSameEntity() {
        Object entity = new Object();
        PersistenceProvider<Object> specificMockProvider = mock(PersistenceProvider.class);

        when(mockProviderInstance.isUnsatisfied()).thenReturn(false);
        when(mockProviderInstance.stream())
                .thenReturn(java.util.stream.Stream.of(specificMockProvider));
        when(specificMockProvider.supports(entity)).thenReturn(false);

        // Re-initialize the provider list in the PersistenceManager
        reinitializeProviders();

        Uni<Object> resultUni = persistenceManager.persist(entity);

        UniAssertSubscriber<Object> subscriber = resultUni.subscribe().withSubscriber(UniAssertSubscriber.create());
        subscriber.awaitItem();

        assertSame(entity, subscriber.getItem());
        verify(specificMockProvider).supports(entity);
        verify(specificMockProvider, never()).persist(any());
    }

    /** Helper method to reinitialize the providers list after changing mock configuration */
    private void reinitializeProviders() {
        try {
            Field providersField = PersistenceManager.class.getDeclaredField("providers");
            providersField.setAccessible(true);
            List<PersistenceProvider<?>> updatedProviders = mockProviderInstance.stream().toList();
            providersField.set(persistenceManager, updatedProviders);
        } catch (Exception e) {
            fail("Failed to reinitialize providers list: " + e.getMessage());
        }
    }

    private void setProviders(List<PersistenceProvider<?>> providers) throws Exception {
        Field providersField = PersistenceManager.class.getDeclaredField("providers");
        providersField.setAccessible(true);
        providersField.set(persistenceManager, providers);
    }

    @Entity
    static class TestEntity {
    }

    private static final class RecordingProvider implements PersistenceProvider<TestEntity> {
        private boolean used;

        @Override
        public Class<TestEntity> type() {
            return TestEntity.class;
        }

        @Override
        public Uni<TestEntity> persist(TestEntity entity) {
            used = true;
            return Uni.createFrom().item(entity);
        }

        @Override
        public boolean supports(Object entity) {
            return entity instanceof TestEntity;
        }

        private boolean used() {
            return used;
        }
    }
}
