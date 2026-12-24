package org.pipelineframework.plugin.persistence;

import java.sql.SQLException;
import java.util.Optional;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.UniAssertSubscriber;
import org.junit.jupiter.api.Test;
import org.pipelineframework.persistence.PersistenceFailureKind;
import org.pipelineframework.step.NonRetryableException;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PersistenceServiceDuplicateKeyTest {

    @Test
    void ignoreDuplicateKeyPolicyHandlesSuppressedPostgresFailure() {
        PersistenceManager manager = mock(PersistenceManager.class);
        PersistenceConfig config = ignorePolicyConfig();
        PersistenceService<TestEntity> service = service(manager, config);

        TestEntity entity = new TestEntity();
        IllegalStateException wrapper = new IllegalStateException("Failed to persist entity");
        wrapper.addSuppressed(new SQLException(
            "duplicate key value violates unique constraint \"paymentrecord_pkey\"",
            "23505"));
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(wrapper));

        UniAssertSubscriber<TestEntity> subscriber = service.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        subscriber.awaitItem();

        assertSame(entity, subscriber.getItem());
        verify(manager).persist(entity);
    }

    @Test
    void ignoreDuplicateKeyPolicyHandlesCauseChainPostgresFailure() {
        PersistenceManager manager = mock(PersistenceManager.class);
        PersistenceService<TestEntity> service = service(manager, ignorePolicyConfig());

        TestEntity entity = new TestEntity();
        IllegalStateException wrapper = new IllegalStateException("Failed to persist entity",
            new SQLException(
                "duplicate key value violates unique constraint \"paymentrecord_pkey\"",
                "23505"));
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(wrapper));

        UniAssertSubscriber<TestEntity> subscriber = service.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        subscriber.awaitItem();

        assertSame(entity, subscriber.getItem());
        verify(manager).persist(entity);
    }

    @Test
    void ignoreDuplicateKeyPolicyFallsBackToDuplicateKeyText() {
        PersistenceManager manager = mock(PersistenceManager.class);
        PersistenceService<TestEntity> service = service(manager, ignorePolicyConfig());

        TestEntity entity = new TestEntity();
        SQLException duplicate = new SQLException("duplicate key value violates unique constraint", "99999");
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(duplicate));

        UniAssertSubscriber<TestEntity> subscriber = service.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        subscriber.awaitItem();

        assertSame(entity, subscriber.getItem());
        verify(manager).persist(entity);
    }

    @Test
    void ignoreDuplicateKeyPolicyRecognizesGenericIntegritySqlStateWithDuplicateText() {
        PersistenceManager manager = mock(PersistenceManager.class);
        PersistenceService<TestEntity> service = service(manager, ignorePolicyConfig());

        TestEntity entity = new TestEntity();
        SQLException duplicate = new SQLException("duplicate key violates unique constraint", "23000");
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(duplicate));

        UniAssertSubscriber<TestEntity> subscriber = service.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        subscriber.awaitItem();

        assertSame(entity, subscriber.getItem());
        verify(manager).persist(entity);
    }

    @Test
    void ignoreDuplicateKeyPolicyDoesNotTreatGenericIntegritySqlStateAsDuplicateKey() {
        PersistenceManager manager = mock(PersistenceManager.class);
        PersistenceService<TestEntity> service = service(manager, ignorePolicyConfig());

        TestEntity entity = new TestEntity();
        SQLException constraintViolation = new SQLException("foreign key constraint violation", "23000");
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(constraintViolation));

        UniAssertSubscriber<TestEntity> subscriber = service.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        subscriber.awaitFailure();

        Throwable thrown = subscriber.getFailure();
        assertTrue(thrown instanceof NonRetryableException);
        assertSame(constraintViolation, thrown.getCause());
        verify(manager).persist(entity);
    }

    @Test
    void upsertDuplicateKeyPolicyPersistsOrUpdates() {
        PersistenceManager manager = mock(PersistenceManager.class);
        PersistenceConfig config = config("upsert");
        PersistenceService<TestEntity> service = service(manager, config);

        TestEntity entity = new TestEntity();
        SQLException duplicate = new SQLException("duplicate key", "23505");
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(duplicate));
        when(manager.persistOrUpdate(entity)).thenReturn(Uni.createFrom().item(entity));

        UniAssertSubscriber<TestEntity> subscriber = service.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        subscriber.awaitItem();

        assertSame(entity, subscriber.getItem());
        verify(manager).persist(entity);
        verify(manager).persistOrUpdate(entity);
    }

    @Test
    void failDuplicateKeyPolicyPropagatesThroughNonTransientWrapper() {
        PersistenceManager manager = mock(PersistenceManager.class);
        PersistenceConfig config = config("fail");
        PersistenceService<TestEntity> service = service(manager, config);

        TestEntity entity = new TestEntity();
        SQLException duplicate = new SQLException("duplicate key", "23505");
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(duplicate));

        UniAssertSubscriber<TestEntity> subscriber = service.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        subscriber.awaitFailure();

        Throwable thrown = subscriber.getFailure();
        assertTrue(thrown instanceof NonRetryableException);
        assertSame(duplicate, thrown.getCause());
        verify(manager).persist(entity);
    }

    @Test
    void mysqlPrimaryKeyDuplicate1062IsIgnoredAndUpserted() {
        PersistenceManager manager = mock(PersistenceManager.class);
        TestEntity entity = new TestEntity();
        SQLException mysqlPkDup = new SQLException(
            "Duplicate entry '42' for key 'orders.PRIMARY'", "23000", 1062);
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(mysqlPkDup));
        when(manager.persistOrUpdate(entity)).thenReturn(Uni.createFrom().item(entity));

        PersistenceService<TestEntity> ignoreService = service(manager, ignorePolicyConfig());
        UniAssertSubscriber<TestEntity> ignoreSub = ignoreService.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        ignoreSub.awaitItem();
        assertSame(entity, ignoreSub.getItem());

        PersistenceService<TestEntity> upsertService = service(manager, config("upsert"));
        UniAssertSubscriber<TestEntity> upsertSub = upsertService.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        upsertSub.awaitItem();
        assertSame(entity, upsertSub.getItem());
        verify(manager).persistOrUpdate(entity);
    }

    @Test
    void mysqlSecondaryUniqueViolation1062IsNotIgnoredOrUpserted() {
        PersistenceManager manager = mock(PersistenceManager.class);
        TestEntity entity = new TestEntity();
        SQLException mysqlSecondaryDup = new SQLException(
            "Duplicate entry 'a@example.com' for key 'orders.uk_email'", "23000", 1062);
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(mysqlSecondaryDup));

        PersistenceService<TestEntity> ignoreService = service(manager, ignorePolicyConfig());
        UniAssertSubscriber<TestEntity> ignoreSub = ignoreService.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        ignoreSub.awaitFailure();
        assertTrue(ignoreSub.getFailure() instanceof NonRetryableException);
        assertSame(mysqlSecondaryDup, ignoreSub.getFailure().getCause());

        PersistenceService<TestEntity> upsertService = service(manager, config("upsert"));
        UniAssertSubscriber<TestEntity> upsertSub = upsertService.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        upsertSub.awaitFailure();
        assertTrue(upsertSub.getFailure() instanceof NonRetryableException);
        assertSame(mysqlSecondaryDup, upsertSub.getFailure().getCause());
        verify(manager, org.mockito.Mockito.never()).persistOrUpdate(entity);
    }

    @Test
    void nativeIgnoreDoesNotSwallowSecondaryUniqueViolation23505() {
        PersistenceManager manager = mock(PersistenceManager.class);
        when(manager.supportsNativeIgnore()).thenReturn(true);
        TestEntity entity = new TestEntity();
        SQLException secondaryUnique = new SQLException(
            "duplicate key value violates unique constraint \"orders_email_key\"",
            "23505");
        when(manager.persistIgnore(entity)).thenReturn(Uni.createFrom().failure(secondaryUnique));

        PersistenceService<TestEntity> ignoreService = service(manager, ignorePolicyConfig());
        UniAssertSubscriber<TestEntity> sub = ignoreService.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        sub.awaitFailure();

        assertTrue(sub.getFailure() instanceof NonRetryableException);
        assertSame(secondaryUnique, sub.getFailure().getCause());
        verify(manager).persistIgnore(entity);
    }

    @Test
    void providerAuthoritativeFailureClassificationHandlesNonSqlProviders() {
        PersistenceManager manager = mock(PersistenceManager.class);
        TestEntity entity = new TestEntity();

        RuntimeException mongoPrimaryDup = new RuntimeException("E11000 custom driver duplicate");
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(mongoPrimaryDup));
        when(manager.classifyFailure(entity, mongoPrimaryDup)).thenReturn(PersistenceFailureKind.PRIMARY_KEY_DUPLICATE);

        PersistenceService<TestEntity> ignoreService = service(manager, ignorePolicyConfig());
        UniAssertSubscriber<TestEntity> pkSub = ignoreService.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        pkSub.awaitItem();
        assertSame(entity, pkSub.getItem());

        RuntimeException mongoSecondaryDup = new RuntimeException("E11000 secondary index");
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(mongoSecondaryDup));
        when(manager.classifyFailure(entity, mongoSecondaryDup)).thenReturn(PersistenceFailureKind.SECONDARY_UNIQUE_VIOLATION);

        UniAssertSubscriber<TestEntity> secSub = ignoreService.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        secSub.awaitFailure();
        assertTrue(secSub.getFailure() instanceof NonRetryableException);

        RuntimeException mongoTransient = new RuntimeException("node stepped down");
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(mongoTransient));
        when(manager.classifyFailure(entity, mongoTransient)).thenReturn(PersistenceFailureKind.TRANSIENT);

        UniAssertSubscriber<TestEntity> transSub = ignoreService.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        transSub.awaitFailure();
        assertSame(mongoTransient, transSub.getFailure());
    }

    @Test
    void mysqlLocalizedSecondaryKey1062FailsClosedWhileLocalizedPrimaryKeyRecovers() {
        PersistenceManager manager = mock(PersistenceManager.class);
        TestEntity entity = new TestEntity();

        // German lc_messages=de_DE secondary unique violation must fail closed
        SQLException germanSecondary = new SQLException(
            "Doppelter Eintrag 'a@example.com' für Schlüssel 'orders.uk_email'", "23000", 1062);
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(germanSecondary));

        PersistenceService<TestEntity> ignoreService = service(manager, ignorePolicyConfig());
        UniAssertSubscriber<TestEntity> secSub = ignoreService.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        secSub.awaitFailure();
        assertTrue(secSub.getFailure() instanceof NonRetryableException);

        // German lc_messages=de_DE PRIMARY key conflict positively identifies PRIMARY and recovers
        SQLException germanPrimary = new SQLException(
            "Doppelter Eintrag '42' für Schlüssel 'orders.PRIMARY'", "23000", 1062);
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(germanPrimary));

        UniAssertSubscriber<TestEntity> pkSub = ignoreService.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        pkSub.awaitItem();
        assertSame(entity, pkSub.getItem());
    }

    @Test
    void upsertRecoveryRemainsBoundedByConfiguredTimeoutAndFailsAsTransient() {
        PersistenceManager manager = mock(PersistenceManager.class);
        when(manager.threadSafety()).thenReturn(org.pipelineframework.parallelism.ThreadSafety.SAFE);
        PersistenceConfig cfg = config("upsert");
        when(cfg.vertxContextTimeoutSeconds()).thenReturn(1);

        TestEntity entity = new TestEntity();
        SQLException mysqlPkDup = new SQLException(
            "Duplicate entry '42' for key 'orders.PRIMARY'", "23000", 1062);
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(mysqlPkDup));
        when(manager.persistOrUpdate(entity)).thenReturn(Uni.createFrom().nothing());

        PersistenceService<TestEntity> upsertService = service(manager, cfg);
        UniAssertSubscriber<TestEntity> sub = upsertService.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        sub.awaitFailure(java.time.Duration.ofSeconds(5));

        assertTrue(sub.getFailure() instanceof io.smallrye.mutiny.TimeoutException,
            "Expected transient Mutiny TimeoutException when upsert recovery stalls, got: " + sub.getFailure());
    }

    private static PersistenceService<TestEntity> service(PersistenceManager manager, PersistenceConfig config) {
        PersistenceService<TestEntity> service = new PersistenceService<>();
        service.persistenceManager = manager;
        service.config = config;
        return service;
    }

    private static PersistenceConfig ignorePolicyConfig() {
        return config("ignore");
    }

    private static PersistenceConfig config(String duplicateKeyPolicy) {
        PersistenceConfig config = mock(PersistenceConfig.class);
        when(config.duplicateKey()).thenReturn(duplicateKeyPolicy);
        when(config.providerClass()).thenReturn(Optional.empty());
        return config;
    }

    static final class TestEntity {
    }
}
