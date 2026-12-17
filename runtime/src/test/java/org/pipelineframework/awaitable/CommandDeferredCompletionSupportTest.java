package org.pipelineframework.awaitable;

import java.net.URI;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import jakarta.enterprise.inject.Instance;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.api.Test;
import org.pipelineframework.awaitable.spi.AwaitInteractionStore;
import org.pipelineframework.awaitable.spi.AwaitUnitStore;
import org.pipelineframework.awaitable.store.InMemoryAwaitInteractionStore;
import org.pipelineframework.awaitable.store.InMemoryAwaitUnitStore;
import org.pipelineframework.command.*;
import org.pipelineframework.connector.*;
import org.pipelineframework.execution.PipelineExecutionContext;
import org.pipelineframework.execution.PipelineExecutionContextHolder;
import org.pipelineframework.invocation.PipelineInvocationContext;
import org.pipelineframework.orchestrator.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public class CommandDeferredCompletionSupportTest {
    private final InMemoryAwaitInteractionStore interactions = new InMemoryAwaitInteractionStore();
    private final InMemoryAwaitUnitStore units = new InMemoryAwaitUnitStore();
    private final InMemoryCommandEffectStore effects = new InMemoryCommandEffectStore();
    private final AwaitResumeTokenService tokens = new AwaitResumeTokenService("test-secret");
    private final PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);

    @AfterEach
    void clearContext() {
        AwaitExecutionContextHolder.clear();
        PipelineExecutionContextHolder.clear();
    }

    @Test
    void synchronousWorkerRequiresConfiguredAuthorityAndScopedTransition() {
        when(config.mode()).thenReturn(OrchestratorMode.SYNC);
        var coordinator = spy(coordinator());
        coordinator.remoteLifecycle = mock(RemoteAwaitWorkerLifecycle.class);
        when(coordinator.remoteLifecycle.enabled()).thenReturn(true);
        var descriptor = new AwaitCompletionDescriptor("StartJob", String.class.getName(), String.class.getName(),
            Duration.ofMinutes(1), "interactionId", "interaction-api", Map.of(), List.of());
        var support = support(coordinator);
        PipelineExecutionContextHolder.set(new PipelineExecutionContext("tenant", "execution", 0));
        AwaitExecutionContextHolder.set(new AwaitExecutionContext("tenant", "execution", 0));
        assertThrows(IllegalStateException.class, () -> support.execute(descriptor, "input",
            ignored -> URI.create("https://app.test/"), ignored -> { throw new AssertionError("No dispatch"); }).await().indefinitely());
        var scope = new AwaitTransitionScope("tenant", "execution", "pipeline", "contract", "release", 1, "transition");
        AwaitExecutionContextHolder.set(new AwaitExecutionContext("tenant", "execution", 0,
            AwaitContinuationMode.DURABLE_HANDOFF, TerminalOutputOwnership.TRANSITION_WORKER, Map.of(),
            Optional.empty(), Optional.empty(), Optional.empty(), Optional.of(scope)));
        var admitted = new IllegalStateException("Authority registration reached");
        doReturn(io.smallrye.mutiny.Uni.createFrom().failure(admitted)).when(coordinator)
            .registerCommandCompletionWithAuthority(any(), any(), any());
        assertSame(admitted, assertThrows(IllegalStateException.class, () -> support.execute(descriptor, "input",
            ignored -> URI.create("https://app.test/"), ignored -> { throw new AssertionError("No dispatch"); }).await().indefinitely()));
        verify(coordinator).registerCommandCompletionWithAuthority(any(), any(), any());
        clearInvocations(coordinator);
        when(coordinator.remoteLifecycle.enabled()).thenReturn(false);
        assertThrows(IllegalStateException.class, () -> support.execute(descriptor, "input",
            ignored -> URI.create("https://app.test/"), ignored -> { throw new AssertionError("No dispatch"); }).await().indefinitely());
        verify(coordinator, never()).registerCommandCompletionWithAuthority(any(), any(), any());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,true", "true,true", "false,false", "true,false"})
    void callbackAndDurableEffectJoinInEitherOrderWithoutRedispatch(boolean ambiguous, boolean callbackFirst) throws Exception {
        when(config.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        var bindings = ConnectorBindingRegistry.fromProviders(List.of(new ConnectorBindingDefinition(
            ConnectorBindingName.of("jobs"), ConnectorProviderId.of("test.jobs"), 1, ConnectorConfigurationDocument.empty())),
            List.of(new JobProvider()));
        bindings.start(ConnectorRuntimeContext.empty()).toCompletableFuture().get(5, TimeUnit.SECONDS);
        var provider = (JobProvider) bindings.providerInstances().getFirst();
        var commands = new CommandStepSupport(new ConnectorRegistry(List.of()), bindings, List.of(effects), config);
        var identity = new ConnectorOperationIdentity(ConnectorProviderId.of("test.jobs"), "start", ConnectorOperationKind.COMMAND, 1);
        var command = CommandDescriptor.nativeCommand("StartJob", new NativeCommandSelector(
            Optional.of(ConnectorBindingName.of("jobs")), identity, 1, CommandPolicy.none()), String.class.getName(),
            String.class.getName(), "test-id", CommandDuplicatePolicy.RETURN_RECORDED, Map.of());
        var selection = new ConnectorCallbackSelection(ConnectorBindingName.of("jobs"), identity, 1,
            provider.operation.callbacks().getFirst(), "test.EndpointResolver", "test.Authenticator");
        var descriptor = new AwaitCompletionDescriptor("StartJob", String.class.getName(), String.class.getName(), "ONE_TO_ONE",
            Duration.ofMinutes(1), "signedResumeToken", "", Map.of(), List.of(), String.class.getName(), String.class.getName(),
            Function.identity(), Function.identity(), "test.Projector", (input, completion, metadata) -> input + ":" + completion,
            true, Optional.of(selection));
        AwaitCoordinator coordinator = coordinator();
        CommandDeferredCompletionSupport support = support(coordinator);
        AtomicReference<AwaitInteractionRecord> registered = new AtomicReference<>();
        AtomicReference<String> token = new AtomicReference<>();
        org.pipelineframework.connector.ProviderCallbackEndpointResolver endpoint = record -> {
            assertEquals(AwaitInteractionStatus.WAITING, interactions.get(record.tenantId(), record.interactionId())
                .await().indefinitely().orElseThrow().status());
            assertTrue(effects.find("tenant", "effect").await().indefinitely().isEmpty());
            registered.set(interactions.get(record.tenantId(), record.interactionId()).await().indefinitely().orElseThrow());
            return URI.create("https://app.test/");
        };
        var invocationPath = org.pipelineframework.invocation.PipelineInvocationContext.root(4)
            .atStep(0).enterRecursive("$root", "Continue").atStep(1).path();
        AwaitExecutionContextHolder.set(new AwaitExecutionContext("tenant", "execution", 0,
            AwaitContinuationMode.DURABLE_HANDOFF, TerminalOutputOwnership.TRANSITION_WORKER,
            Map.of(), Optional.empty(), Optional.empty(), Optional.of(invocationPath)));
        PipelineExecutionContextHolder.set(new PipelineExecutionContext("tenant", "execution", 0));
        CompletableFuture<String> result = support.<String, String>execute(descriptor, "input", endpoint,
            callback -> commands.<String, String>execute(command, (ignored, input) -> "effect", "input", callback))
            .subscribeAsCompletionStage().toCompletableFuture();
        assertTrue(provider.operation.entered.await(5, TimeUnit.SECONDS));
        var record = registered.get();
        assertEquals(Optional.of(invocationPath), record.invocationPath());
        var callbackUri = provider.operation.callback.orElseThrow().callbackUri();
        token.set(callbackUri.getPath().substring(("/" + CommandDeferredCompletionSupport.CALLBACK_PATH).length()));
        assertEquals("https://app.test/pipeline/callbacks/" + token.get(), callbackUri.toString());
        assertEquals(CommandEffectStatus.DISPATCHING, effects.find("tenant", "effect").await().indefinitely().orElseThrow().status());
        assertThrows(AwaitSuspendedException.class, () -> support(coordinator()).execute(descriptor, "input",
            ignored -> URI.create("https://app.test/"),
            callback -> commands.execute(command, (ignored, input) -> "effect", "input", callback))
            .await().atMost(Duration.ofSeconds(5)));
        assertEquals(AwaitInteractionStatus.DISPATCHING,
            interactions.get("tenant", record.interactionId()).await().indefinitely().orElseThrow().status());
        assertEquals(1, provider.operation.dispatches.get());
        CommandOutcome<String> outcome = ambiguous ? new CommandOutcome.Ambiguous<>("unknown", List.of())
            : new CommandOutcome.Succeeded<>("accepted", CommandConfirmation.none(), List.of());
        if (!callbackFirst) {
            provider.operation.response.complete(outcome);
            var suspended = assertThrows(java.util.concurrent.ExecutionException.class,
                () -> result.get(5, TimeUnit.SECONDS));
            assertInstanceOf(AwaitSuspendedException.class, suspended.getCause());
            assertEquals(AwaitInteractionStatus.DISPATCHED,
                interactions.get("tenant", record.interactionId()).await().indefinitely().orElseThrow().status());
            assertThrows(AwaitSuspendedException.class, () -> support(coordinator()).execute(descriptor, "input",
                ignored -> { throw new AssertionError("pending recovery must reuse callback authority"); },
                ignored -> { throw new AssertionError("settled effect must not dispatch again"); }).await().indefinitely());
        }
        var observed = coordinator.complete(new AwaitCompletionCommand("tenant", record.interactionId(), record.correlationId(),
            token.get(), "completion", "done", "provider", System.currentTimeMillis())).await().indefinitely();
        if (!callbackFirst) {
            assertEquals(AwaitInteractionStatus.COMPLETED, observed.record().status());
            assertEquals("input:done", coordinator.resumePayload(observed.record()));
            assertEquals(ambiguous ? CommandEffectStatus.AMBIGUOUS : CommandEffectStatus.SUCCEEDED,
                effects.find("tenant", "effect").await().indefinitely().orElseThrow().status());
            // Ordinary Await admission owns late-callback continuation. Redelivery of
            // the original Command must not also return a result to its worker.
            assertThrows(AwaitSuspendedException.class, () -> support(coordinator()).execute(descriptor, "input",
                ignored -> { throw new AssertionError("completed recovery must reuse callback authority"); },
                ignored -> { throw new AssertionError("completed effect must not dispatch again"); })
                .await().atMost(Duration.ofSeconds(5)));
            assertEquals(1, provider.operation.dispatches.get());
            return;
        }
        assertEquals(AwaitInteractionStatus.COMPLETION_OBSERVED, observed.record().status());
        assertFalse(result.isDone());
        assertNotEquals(AwaitUnitStatus.COMPLETED, units.get("tenant", record.unitId()).await().indefinitely().orElseThrow().status());
        provider.operation.response.complete(outcome);
        assertEquals("input:done", result.get(5, TimeUnit.SECONDS));
        var effect = effects.find("tenant", "effect").await().indefinitely().orElseThrow();
        assertEquals(ambiguous ? CommandEffectStatus.AMBIGUOUS : CommandEffectStatus.SUCCEEDED, effect.status());
        assertFalse(effect.toString().contains(token.get()));
        var restarted = support(coordinator());
        assertEquals("input:done", restarted.<String, String>execute(descriptor, "input",
            ignored -> { throw new AssertionError("completed interaction must not resolve a fresh URI"); },
            ignored -> { throw new AssertionError("completed interaction must not invoke Command again"); })
            .await().atMost(Duration.ofSeconds(5)));
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "false,false,false,false", "true,false,false,false", "true,true,false,false", "true,false,true,false",
        "false,false,false,true", "true,false,false,true"
    })
    void acknowledgedCompletionJoinsBothOrdersAndRejectsMismatchedCallback(boolean callbackFirst,
        boolean projectionUnavailableOnce, boolean acknowledgeAfterDeadline, boolean nested) throws Exception {
        when(config.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        var bindings = ConnectorBindingRegistry.fromProviders(List.of(new ConnectorBindingDefinition(
            ConnectorBindingName.of("jobs"), ConnectorProviderId.of("test.jobs"), 1, ConnectorConfigurationDocument.empty())),
            List.of(new JobProvider()));
        bindings.start(ConnectorRuntimeContext.empty()).toCompletableFuture().get(5, TimeUnit.SECONDS);
        var provider = (JobProvider) bindings.providerInstances().getFirst();
        var commands = new CommandStepSupport(new ConnectorRegistry(List.of()), bindings, List.of(effects), config);
        var identity = new ConnectorOperationIdentity(ConnectorProviderId.of("test.jobs"), "start", ConnectorOperationKind.COMMAND, 1);
        var command = CommandDescriptor.nativeCommand("StartJob", new NativeCommandSelector(
            Optional.of(ConnectorBindingName.of("jobs")), identity, 1, CommandPolicy.none()), String.class.getName(),
            String.class.getName(), "test-id", CommandDuplicatePolicy.RETURN_RECORDED, Map.of());
        var selection = new ConnectorCallbackSelection(ConnectorBindingName.of("jobs"), identity, 1,
            provider.operation.callbacks().getFirst(), "test.EndpointResolver", "test.Authenticator");
        var failProjection = new java.util.concurrent.atomic.AtomicBoolean(projectionUnavailableOnce);
        var descriptor = new AwaitCompletionDescriptor("StartJob", String.class.getName(), String.class.getName(), "ONE_TO_ONE",
            Duration.ofMinutes(1),
            "signedResumeToken", "", Map.of(), List.of(), String.class.getName(), String.class.getName(),
            Function.identity(), Function.identity(), "test.AckProjector", null,
            true, Optional.of(selection), String.class.getName(),
            (input, acknowledgement, completion, metadata) -> {
                if (failProjection.getAndSet(false)) {
                    throw new IllegalStateException("projector temporarily unavailable");
                }
                if (!completion.equals(acknowledgement)) {
                    throw new CommandCompletionRejectedException("callback does not match acknowledgement");
                }
                return input + ":" + acknowledgement;
            });
        AwaitCoordinator coordinator = coordinator();
        CommandDeferredCompletionSupport support = support(coordinator);
        AtomicReference<AwaitInteractionRecord> registered = new AtomicReference<>();
        var invocationPath = nested
            ? Optional.of(PipelineInvocationContext.root(4).atStep(0).enter("verify-node", "Verify upstream", false)
                .atStep(0).path())
            : Optional.<org.pipelineframework.invocation.PipelineInvocationPath>empty();
        AwaitExecutionContextHolder.set(new AwaitExecutionContext("tenant", "execution", 0,
            AwaitContinuationMode.DURABLE_HANDOFF, TerminalOutputOwnership.TRANSITION_WORKER,
            Map.of(), Optional.empty(), Optional.empty(), invocationPath));
        PipelineExecutionContextHolder.set(new PipelineExecutionContext("tenant", "execution", 0));
        CompletableFuture<String> result = support.<String, String>execute(descriptor, "input", record -> {
            registered.set(interactions.get(record.tenantId(), record.interactionId()).await().indefinitely().orElseThrow());
            return URI.create("https://app.test/");
        }, callback -> commands.<String, String>execute(command, (ignored, input) -> "effect", "input", callback))
            .subscribeAsCompletionStage().toCompletableFuture();
        assertTrue(provider.operation.entered.await(5, TimeUnit.SECONDS));
        var record = registered.get();
        assertEquals(AwaitCompletionDescriptor.CONNECTOR_CALLBACK_TRANSPORT, record.transportType());
        assertEquals(invocationPath, record.invocationPath());
        String token = provider.operation.callback.orElseThrow().callbackUri().getPath()
            .substring(("/" + CommandDeferredCompletionSupport.CALLBACK_PATH).length());
        if (callbackFirst) {
            var staged = coordinator.complete(new AwaitCompletionCommand("tenant", record.interactionId(),
                record.correlationId(), token, "early", "accepted", "provider", System.currentTimeMillis()))
                .await().indefinitely();
            assertEquals(AwaitInteractionStatus.COMPLETION_OBSERVED, staged.record().status());
            assertEquals(invocationPath, staged.record().invocationPath());
            assertTrue(staged.record().commandAcknowledgement().isEmpty());
            assertEquals(Optional.of("accepted"), staged.record().stagedCompletionPayload());
            assertFalse(result.isDone());
        }
        if (acknowledgeAfterDeadline) {
            expireStoredDeadlineAfterStaging(record.interactionId());
        }
        provider.operation.response.complete(new CommandOutcome.Succeeded<>("accepted", CommandConfirmation.none(), List.of()));
        if (acknowledgeAfterDeadline) {
            var failure = assertThrows(java.util.concurrent.ExecutionException.class,
                () -> result.get(5, TimeUnit.SECONDS));
            assertInstanceOf(AwaitInteractionTerminalException.class, failure.getCause());
            var timedOut = interactions.get("tenant", record.interactionId()).await().indefinitely().orElseThrow();
            assertEquals(AwaitInteractionStatus.TIMED_OUT, timedOut.status());
            assertEquals(Optional.of("accepted"), timedOut.commandAcknowledgement());
            assertEquals(Optional.of("accepted"), timedOut.stagedCompletionPayload());
            assertEquals(1, provider.operation.dispatches.get());
            return;
        }
        if (callbackFirst && projectionUnavailableOnce) {
            var suspended = assertThrows(java.util.concurrent.ExecutionException.class,
                () -> result.get(5, TimeUnit.SECONDS));
            assertInstanceOf(AwaitSuspendedException.class, suspended.getCause());
            var pending = interactions.get("tenant", record.interactionId()).await().indefinitely().orElseThrow();
            assertEquals(AwaitInteractionStatus.COMPLETION_OBSERVED, pending.status());
            assertEquals(Optional.of("accepted"), pending.commandAcknowledgement());
            assertEquals(Optional.of("accepted"), pending.stagedCompletionPayload());
            assertEquals(Boolean.TRUE, pending.transportMetadata().get("completionProjectionPending"));
            assertEquals("input:accepted", support(coordinator()).<String, String>execute(descriptor, "input",
                ignored -> URI.create("https://app.test/"),
                callback -> commands.<String, String>execute(command, (ignored, input) -> "effect", "input", callback))
                .await().atMost(Duration.ofSeconds(5)));
        } else if (callbackFirst) {
            assertEquals("input:accepted", result.get(5, TimeUnit.SECONDS));
        } else {
            var suspended = assertThrows(java.util.concurrent.ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
            assertInstanceOf(AwaitSuspendedException.class, suspended.getCause());
            var dispatched = interactions.get("tenant", record.interactionId()).await().indefinitely().orElseThrow();
            assertEquals(Optional.of("accepted"), dispatched.commandAcknowledgement());
            assertEquals(AwaitInteractionStatus.DISPATCHED, dispatched.status());
            assertThrows(CommandCompletionRejectedException.class, () -> coordinator.complete(new AwaitCompletionCommand(
                "tenant", record.interactionId(), record.correlationId(), token, "bad", "wrong", "provider",
                System.currentTimeMillis())).await().indefinitely());
            assertEquals(AwaitInteractionStatus.DISPATCHED, interactions.get("tenant", record.interactionId())
                .await().indefinitely().orElseThrow().status());
            var legacyRecovery = coordinator();
            legacyRecovery.descriptorFactory.register(new AwaitCompletionDescriptor("StartJob",
                String.class.getName(), String.class.getName(), "ONE_TO_ONE", Duration.ofMinutes(1),
                "signedResumeToken", "", Map.of(), List.of(), String.class.getName(), String.class.getName(),
                Function.identity(), Function.identity(), "test.AckProjector",
                (input, completion, metadata) -> input + ":" + completion, true, Optional.of(selection)));
            var incompatibleRelease = assertThrows(IllegalStateException.class,
                () -> legacyRecovery.complete(new AwaitCompletionCommand("tenant", record.interactionId(),
                    record.correlationId(), token, "good", "accepted", "provider", System.currentTimeMillis()))
                    .await().indefinitely());
            assertTrue(incompatibleRelease.getMessage().contains("Command completion mode"));
            var completed = coordinator.complete(new AwaitCompletionCommand("tenant", record.interactionId(),
                record.correlationId(), token, "good", "accepted", "provider", System.currentTimeMillis()))
                .await().indefinitely();
            assertEquals("input:accepted", coordinator.resumePayload(completed.record()));
            assertTrue(coordinator.complete(new AwaitCompletionCommand("tenant", record.interactionId(),
                record.correlationId(), token, "good", "accepted", "provider", System.currentTimeMillis()))
                .await().indefinitely().duplicate());
        }
        assertEquals(1, provider.operation.dispatches.get());
        assertEquals(Optional.of("accepted"), interactions.get("tenant", record.interactionId())
            .await().indefinitely().orElseThrow().commandAcknowledgement());
        var completedRecord = interactions.get("tenant", record.interactionId()).await().indefinitely().orElseThrow();
        assertEquals(invocationPath, completedRecord.invocationPath());
        var admission = interactions.getCompletionAdmission("tenant", record.interactionId())
            .await().indefinitely().orElseThrow();
        assertEquals(completedRecord.updatedAtEpochMs(), admission.firstAdmittedAtEpochMs());
        assertTrue(interactions.findOpenCompletions("tenant", 100, Optional.empty()).await().indefinitely()
            .admissions().contains(admission));
        interactions.retireCompletionAdmission(admission).await().indefinitely();
        assertFalse(interactions.findOpenCompletions("tenant", 100, Optional.empty()).await().indefinitely()
            .admissions().contains(admission));
        assertEquals(Optional.of(admission), interactions.getCompletionAdmission("tenant", record.interactionId())
            .await().indefinitely());
    }

    private void expireStoredDeadlineAfterStaging(String interactionId) throws ReflectiveOperationException {
        var lockField = InMemoryAwaitInteractionStore.class.getDeclaredField("lock");
        var recordsField = InMemoryAwaitInteractionStore.class.getDeclaredField("interactionsByScopedId");
        lockField.setAccessible(true);
        recordsField.setAccessible(true);
        synchronized (lockField.get(interactions)) {
            @SuppressWarnings("unchecked")
            var records = (Map<String, AwaitInteractionRecord>) recordsField.get(interactions);
            var entry = records.entrySet().stream()
                .filter(candidate -> candidate.getValue().interactionId().equals(interactionId))
                .findFirst().orElseThrow();
            var current = entry.getValue();
            assertEquals(AwaitInteractionStatus.COMPLETION_OBSERVED, current.status());
            entry.setValue(new AwaitInteractionRecord(current.tenantId(), current.executionId(), current.stepId(),
                current.stepIndex(), current.outputType(), current.interactionId(), current.correlationId(),
                current.causationId(), current.idempotencyKey(), current.version(), current.status(),
                current.requestPayload(), current.responsePayload(), current.unitId(), current.itemIndex(),
                current.actor(), current.assignee(), current.group(), current.transportType(),
                current.transportMetadata(), System.currentTimeMillis() - 1L, current.createdAtEpochMs(),
                current.updatedAtEpochMs(), current.ttlEpochS(), current.transportOutputType(),
                current.commandAcknowledgement(), current.stagedCompletionPayload()));
        }
    }

    @Test
    void dispatchesStaticBrokerReplyWithoutEndpointResolverSupplyingCorrelationAndSignedResumeToken() throws Exception {
        when(config.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        var bindings = ConnectorBindingRegistry.fromProviders(List.of(new ConnectorBindingDefinition(
            ConnectorBindingName.of("events"), ConnectorProviderId.of("test.jobs"), 1, ConnectorConfigurationDocument.empty())),
            List.of(new JobProvider()));
        bindings.start(ConnectorRuntimeContext.empty()).toCompletableFuture().get(5, TimeUnit.SECONDS);
        var provider = (JobProvider) bindings.providerInstances().getFirst();
        var commands = new CommandStepSupport(new ConnectorRegistry(List.of()), bindings, List.of(effects), config);
        var identity = new ConnectorOperationIdentity(ConnectorProviderId.of("test.jobs"), "start", ConnectorOperationKind.COMMAND, 1);
        var command = CommandDescriptor.nativeCommand("CheckRisk", new NativeCommandSelector(
            Optional.of(ConnectorBindingName.of("events")), identity, 1, CommandPolicy.none()), String.class.getName(),
            String.class.getName(), "test-id", CommandDuplicatePolicy.RETURN_RECORDED, Map.of());
        var selection = new ConnectorCallbackSelection(ConnectorBindingName.of("events"), identity, 1,
            provider.operation.callbacks().getFirst(), Optional.empty(), "test.Authenticator");
        assertFalse(selection.contractMetadata().containsKey("endpointResolver"));
        var descriptor = new AwaitCompletionDescriptor("CheckRisk", String.class.getName(), String.class.getName(), "ONE_TO_ONE",
            Duration.ofMinutes(1), "signedResumeToken", "", Map.of(), List.of(), String.class.getName(), String.class.getName(),
            Function.identity(), Function.identity(), "test.Projector", (input, completion, metadata) -> input + ":" + completion,
            true, Optional.of(selection));
        AwaitCoordinator coordinator = coordinator();
        CommandDeferredCompletionSupport support = support(coordinator);
        AwaitExecutionContextHolder.set(new AwaitExecutionContext("tenant", "execution", 0,
            AwaitContinuationMode.DURABLE_HANDOFF, TerminalOutputOwnership.TRANSITION_WORKER, Map.of(), Optional.empty()));
        PipelineExecutionContextHolder.set(new PipelineExecutionContext("tenant", "execution", 0));

        CompletableFuture<String> result = support.<String, String>execute(descriptor, "order-1",
            callback -> commands.<String, String>execute(command, (ignored, input) -> "effect-1", "order-1", callback))
            .subscribeAsCompletionStage().toCompletableFuture();
        assertTrue(provider.operation.entered.await(5, TimeUnit.SECONDS));

        var ctx = provider.operation.callback.orElseThrow();
        assertTrue(ctx.optionalCallbackUri().isEmpty());
        assertTrue(ctx.correlationId().isPresent());
        assertTrue(ctx.resumeToken().isPresent());
        provider.operation.response.complete(new CommandOutcome.Succeeded<>("queued", CommandConfirmation.none(), List.of()));
        var suspended = assertThrows(java.util.concurrent.ExecutionException.class,
            () -> result.get(5, TimeUnit.SECONDS));
        assertInstanceOf(AwaitSuspendedException.class, suspended.getCause());

        // Signed token resolves directly via coordinator.resolveCallback without any HTTP endpointResolver
        AwaitInteractionRecord resolved = coordinator.resolveCallback(ctx.resumeToken().orElseThrow(), System.currentTimeMillis())
            .await().atMost(Duration.ofSeconds(5));
        assertEquals(ctx.correlationId().orElseThrow(), resolved.correlationId());
    }

    private AwaitCoordinator coordinator() {
        var coordinator = new AwaitCoordinator();
        coordinator.interactionStores = instances(interactions);
        coordinator.unitStores = instances(units);
        coordinator.orchestratorConfig = config;
        coordinator.resumeTokenService = tokens;
        coordinator.descriptorFactory = new AwaitCompletionDescriptorRegistry();
        return coordinator;
    }

    private CommandDeferredCompletionSupport support(AwaitCoordinator coordinator) {
        var support = new CommandDeferredCompletionSupport();
        support.coordinator = coordinator;
        support.tokens = tokens;
        support.config = config;
        return support;
    }

    @SuppressWarnings("unchecked")
    private <T> Instance<T> instances(T value) {
        Instance<T> instance = mock(Instance.class);
        when(instance.stream()).thenAnswer(ignored -> java.util.stream.Stream.of(value));
        return instance;
    }

    public record JobConfiguration() { }

    public static final class JobProvider implements ConnectorProvider<Void> {
        final JobOperation operation = new JobOperation();
        @Override public ConnectorProviderId id() { return ConnectorProviderId.of("test.jobs"); }
        @Override public ConnectorProviderVersion version() { return new ConnectorProviderVersion(1, 0); }
        @Override public Collection<? extends ConnectorOperation> operations() { return List.of(operation); }
    }

    public static final class JobOperation implements CommandOperation<String, JobConfiguration, String> {
        final CompletableFuture<CommandOutcome<String>> response = new CompletableFuture<>();
        final CountDownLatch entered = new CountDownLatch(1);
        final java.util.concurrent.atomic.AtomicInteger dispatches = new java.util.concurrent.atomic.AtomicInteger();
        Optional<ConnectorCallbackContext> callback = Optional.empty();
        @Override public String id() { return "start"; }
        @Override public Optional<ConnectorConfigSchema<JobConfiguration>> configurationSchema() {
            return Optional.of(ConnectorConfigSchema.record(JobConfiguration.class, "test.jobs.start", 1));
        }
        @Override public List<ConnectorOperationCallbackDescriptor> callbacks() {
            return List.of(new ConnectorOperationCallbackDescriptor("completed",
                new ConnectorOperationTypeContract(String.class.getName(), Optional.empty()), true));
        }
        @Override public CompletionStage<CommandOutcome<String>> dispatch(CommandInvocation<String, JobConfiguration> invocation) {
            dispatches.incrementAndGet();
            callback = invocation.callbackContext();
            entered.countDown();
            return response;
        }
    }
}
