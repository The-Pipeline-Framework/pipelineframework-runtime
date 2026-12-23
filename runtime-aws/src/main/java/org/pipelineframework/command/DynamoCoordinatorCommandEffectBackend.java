package org.pipelineframework.command;

import java.util.Objects;
import java.util.Optional;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.pipelineframework.orchestrator.RegisteredRestWorkerTargets;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;

/**
 * Coordinator-owned DynamoDB backend for {@code RestCommandEffectResource}.
 *
 * <p>Operates strictly in app-free opaque mode over {@link DynamoCommandEffectStore} so the shared
 * Regional Coordinator never loads customer domain classes while preserving exact
 * {@code PersistedSnapshotV3} compatibility, {@code (tenantId, pipelineId)} partition isolation,
 * active recovery-binding release pinning, and conditional-revision concurrency guarantees.</p>
 */
@ApplicationScoped
public class DynamoCoordinatorCommandEffectBackend implements CoordinatorCommandEffectBackend {
    private final Instance<DynamoDbClient> clients;
    private final CommandEffectStoreConfig config;
    private final Optional<String> durableTableOverride;
    private final DynamoCommandEffectStore fixedStore;
    private volatile DynamoCommandEffectStore lazyStore;

    @Inject
    public DynamoCoordinatorCommandEffectBackend(
        Instance<DynamoDbClient> clients,
        CommandEffectStoreConfig config,
        @ConfigProperty(name = "tpf.aws.durable.command-effect-table") Optional<String> durableTableOverride
    ) {
        this.clients = clients;
        this.config = config;
        this.durableTableOverride = durableTableOverride == null ? Optional.empty() : durableTableOverride;
        this.fixedStore = null;
    }

    /** Creates a directly bound backend for tests or explicit wiring. */
    public DynamoCoordinatorCommandEffectBackend(DynamoDbClient client, String tableName) {
        this.clients = null;
        this.config = null;
        this.durableTableOverride = Optional.empty();
        this.fixedStore = DynamoCommandEffectStore.opaque(
            Objects.requireNonNull(client, "DynamoDB client must not be null"),
            tableName);
    }

    @Override
    public boolean isConfigured() {
        if (fixedStore != null) {
            return true;
        }
        return resolvedTableName().isPresent() && clients != null && clients.isResolvable();
    }

    @Override
    public Uni<CommandEffectResponse> find(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectFindRequest request
    ) {
        return store().findEncoded(worker, request.commandId())
            .map(found -> found.map(CommandEffectResponse::of).orElseGet(CommandEffectResponse::empty));
    }

    @Override
    public Uni<CommandEffectResponse> createPending(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectCreatePendingRequest request
    ) {
        return store().createPendingEncoded(worker, request).map(CommandEffectResponse::of);
    }

    @Override
    public Uni<CommandEffectResponse> createAttempt(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectCreateAttemptRequest request
    ) {
        return store().createAttemptEncoded(worker, request).map(CommandEffectResponse::of);
    }

    @Override
    public Uni<CommandEffectResponse> claimPendingDispatch(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectClaimDispatchRequest request
    ) {
        return store().claimPendingDispatchEncoded(worker, request).map(CommandEffectResponse::of);
    }

    @Override
    public Uni<CommandEffectResponse> reconcileSucceeded(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectReconcileSucceededRequest request
    ) {
        return store().reconcileSucceededEncoded(worker, request).map(CommandEffectResponse::of);
    }

    @Override
    public Uni<CommandEffectResponse> markDispatching(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectMarkDispatchingRequest request
    ) {
        return store().markDispatchingEncoded(worker, request).map(CommandEffectResponse::of);
    }

    @Override
    public Uni<CommandEffectResponse> markSucceeded(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectMarkSucceededRequest request
    ) {
        return store().markSucceededEncoded(worker, request).map(CommandEffectResponse::of);
    }

    @Override
    public Uni<CommandEffectResponse> markOutcome(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectMarkOutcomeRequest request
    ) {
        return store().markOutcomeEncoded(worker, request).map(CommandEffectResponse::of);
    }

    private DynamoCommandEffectStore store() {
        if (fixedStore != null) {
            return fixedStore;
        }
        DynamoCommandEffectStore cached = lazyStore;
        if (cached != null) {
            return cached;
        }
        synchronized (this) {
            if (lazyStore == null) {
                String tableName = resolvedTableName().orElseThrow(() ->
                    new CommandEffectStoreException("Coordinator command-effect DynamoDB table is not configured"));
                if (clients == null || !clients.isResolvable()) {
                    throw new CommandEffectStoreException("DynamoDB client is not available for Coordinator command effects");
                }
                lazyStore = DynamoCommandEffectStore.opaque(clients.get(), tableName);
            }
            return lazyStore;
        }
    }

    private Optional<String> resolvedTableName() {
        Optional<String> fromConfig = Optional.ofNullable(config)
            .map(CommandEffectStoreConfig::coordinator)
            .flatMap(CommandEffectStoreConfig.Coordinator::table)
            .map(String::trim)
            .filter(value -> !value.isEmpty());
        if (fromConfig.isPresent()) {
            return fromConfig;
        }
        return durableTableOverride.map(String::trim).filter(value -> !value.isEmpty());
    }
}
