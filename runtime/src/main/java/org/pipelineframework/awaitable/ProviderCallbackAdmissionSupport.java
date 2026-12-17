package org.pipelineframework.awaitable;

import java.util.Objects;
import java.util.Optional;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.pipelineframework.PipelineExecutionService;
import org.pipelineframework.connector.ProviderCallbackActor;
import org.pipelineframework.connector.ProviderCallbackAuthenticationRequest;
import org.pipelineframework.connector.ProviderCallbackAuthenticator;

/**
 * Shared runtime admission support for both HTTP callbacks and broker-delivered asynchronous replies.
 *
 * <p>Centralises signed-token lookup, CDI {@link ProviderCallbackAuthenticator} resolution, and
 * {@link PipelineExecutionService#completeAwaitInteraction} admission so provider adapters stay lean.</p>
 */
@ApplicationScoped
public class ProviderCallbackAdmissionSupport {
    @Inject AwaitCoordinator coordinator;
    @Inject PipelineExecutionService executions;
    @Inject @Any Instance<ProviderCallbackAuthenticator> authenticators;

    public ProviderCallbackAdmissionSupport() {
    }

    public ProviderCallbackAdmissionSupport(
        AwaitCoordinator coordinator,
        PipelineExecutionService executions,
        Instance<ProviderCallbackAuthenticator> authenticators
    ) {
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.executions = Objects.requireNonNull(executions, "executions");
        this.authenticators = Objects.requireNonNull(authenticators, "authenticators");
    }

    public Uni<AwaitInteractionRecord> resolveCallback(String token) {
        Objects.requireNonNull(token, "token");
        return Uni.createFrom().deferred(() -> coordinator.resolveCallback(token, System.currentTimeMillis()))
            .emitOn(Infrastructure.getDefaultExecutor());
    }

    public AwaitCompletionDescriptor callbackDescriptor(AwaitInteractionRecord record) {
        return coordinator.callbackDescriptor(Objects.requireNonNull(record, "record"));
    }

    public Uni<Optional<ProviderCallbackActor>> authenticate(
        ConnectorCallbackSelection selection,
        ProviderCallbackAuthenticationRequest authRequest,
        ClassLoader loader
    ) {
        Objects.requireNonNull(selection, "selection");
        Objects.requireNonNull(authRequest, "authRequest");
        Objects.requireNonNull(loader, "loader");
        return Uni.createFrom().completionStage(() -> resolveAuthenticator(selection, loader).authenticate(authRequest))
            .emitOn(Infrastructure.getDefaultExecutor());
    }

    public Uni<AwaitCompletionResult> complete(
        AwaitInteractionRecord record,
        String token,
        String sourceId,
        Object canonicalPayload,
        ProviderCallbackActor actor
    ) {
        Objects.requireNonNull(record, "record");
        Objects.requireNonNull(token, "token");
        Objects.requireNonNull(sourceId, "sourceId");
        Objects.requireNonNull(canonicalPayload, "canonicalPayload");
        Objects.requireNonNull(actor, "actor");
        return executions.completeAwaitInteraction(new AwaitCompletionCommand(
            record.tenantId(),
            record.interactionId(),
            record.correlationId(),
            token,
            sourceId,
            canonicalPayload,
            actor.value(),
            System.currentTimeMillis()));
    }

    private ProviderCallbackAuthenticator resolveAuthenticator(ConnectorCallbackSelection selection, ClassLoader loader) {
        try {
            Class<? extends ProviderCallbackAuthenticator> type =
                Class.forName(selection.authenticatorClass(), false, loader)
                    .asSubclass(ProviderCallbackAuthenticator.class);
            return authenticators.select(type).get();
        } catch (ReflectiveOperationException failure) {
            throw new IllegalStateException("Callback authenticator unavailable", failure);
        }
    }
}
