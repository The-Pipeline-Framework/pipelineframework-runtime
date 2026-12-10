package org.pipelineframework.orchestrator;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;
import java.util.stream.StreamSupport;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;

import org.pipelineframework.orchestrator.release.FileBackedPipelineReleaseRegistry;
import org.pipelineframework.orchestrator.release.InMemoryPipelineReleaseRegistry;
import org.pipelineframework.orchestrator.release.PipelineReleaseRegistry;
import org.pipelineframework.orchestrator.release.PipelineReleaseRegistryProvider;
import org.pipelineframework.orchestrator.worker.InMemoryPipelineWorkerRegistry;
import org.pipelineframework.orchestrator.worker.PipelineWorkerRegistry;
import org.pipelineframework.orchestrator.worker.PipelineWorkerRegistryProvider;

/**
 * Selects release runtime collaborators from orchestrator config and optional extension SPI providers.
 */
@ApplicationScoped
public class PipelineReleaseRuntimeBeans {

    public static final String DEFAULT_RELEASE_STORAGE_ROOT = "target/tpf-releases";

    @Inject
    PipelineOrchestratorConfig orchestratorConfig;

    @Inject
    Instance<PipelineReleaseArtifactStoreProvider> artifactStoreProviders;

    @Inject
    Instance<PipelineReleaseRegistryProvider> releaseRegistryProviders;

    @Inject
    Instance<PipelineWorkerRegistryProvider> workerRegistryProviders;

    @Produces
    @ApplicationScoped
    PipelineReleaseArtifactStore pipelineReleaseArtifactStore() {
        String provider = orchestratorConfig == null
            || orchestratorConfig.releases() == null
            || orchestratorConfig.releases().storage() == null
                ? "local"
                : orchestratorConfig.releases().storage().provider();
        if (provider == null || provider.isBlank() || "local".equalsIgnoreCase(provider)) {
            return new LocalPipelineReleaseArtifactStore(storageRoot());
        }
        Optional<PipelineReleaseArtifactStoreProvider> match = findProvider(
            artifactStoreProviders, provider, PipelineReleaseArtifactStoreProvider::providerName);
        if (match.isPresent()) {
            return match.orElseThrow().create(orchestratorConfig);
        }
        throw new IllegalStateException(
            "Unsupported pipeline.orchestrator.releases.storage.provider '" + provider + "'"
                + ("s3".equalsIgnoreCase(provider) ? " (add org.pipelineframework:pipelineframework-runtime-aws)" : ""));
    }

    void closePipelineReleaseArtifactStore(@Disposes PipelineReleaseArtifactStore store) {
        store.close();
    }

    @Produces
    @ApplicationScoped
    PipelineReleaseRegistry pipelineReleaseRegistry() {
        String provider = orchestratorConfig == null
            || orchestratorConfig.releases() == null
            || orchestratorConfig.releases().registry() == null
                ? "memory"
                : orchestratorConfig.releases().registry().provider();
        if (provider == null || provider.isBlank() || "memory".equalsIgnoreCase(provider)) {
            return new InMemoryPipelineReleaseRegistry();
        }
        if ("file".equalsIgnoreCase(provider)) {
            return new FileBackedPipelineReleaseRegistry(storageRoot());
        }
        Optional<PipelineReleaseRegistryProvider> match = findProvider(
            releaseRegistryProviders, provider, PipelineReleaseRegistryProvider::providerName);
        if (match.isPresent()) {
            return match.orElseThrow().create(orchestratorConfig);
        }
        throw new IllegalStateException(
            "Unsupported pipeline.orchestrator.releases.registry.provider '" + provider + "'"
                + ("dynamo".equalsIgnoreCase(provider) ? " (add org.pipelineframework:pipelineframework-runtime-aws)" : ""));
    }

    @Produces
    @ApplicationScoped
    PipelineWorkerRegistry pipelineWorkerRegistry() {
        String provider = orchestratorConfig == null
            || orchestratorConfig.worker() == null
            || orchestratorConfig.worker().lifecycle() == null
                ? "memory"
                : orchestratorConfig.worker().lifecycle().provider();
        if (provider == null || provider.isBlank() || "memory".equalsIgnoreCase(provider)) {
            return new InMemoryPipelineWorkerRegistry();
        }
        Optional<PipelineWorkerRegistryProvider> match = findProvider(
            workerRegistryProviders, provider, PipelineWorkerRegistryProvider::providerName);
        if (match.isPresent()) {
            return match.orElseThrow().create(orchestratorConfig);
        }
        throw new IllegalStateException(
            "Unsupported pipeline.orchestrator.worker.lifecycle.provider '" + provider + "'"
                + ("dynamo".equalsIgnoreCase(provider) ? " (add org.pipelineframework:pipelineframework-runtime-aws)" : ""));
    }

    private static <T> Optional<T> findProvider(
        Iterable<T> providers,
        String configured,
        java.util.function.Function<T, String> nameFn
    ) {
        if (providers == null) {
            return Optional.empty();
        }
        java.util.List<T> matches = StreamSupport.stream(providers.spliterator(), false)
            .filter(candidate -> configured.equalsIgnoreCase(nameFn.apply(candidate)))
            .toList();
        if (matches.size() > 1) {
            throw new IllegalStateException("Multiple providers registered for '" + configured + "'");
        }
        return matches.isEmpty() ? Optional.empty() : Optional.of(matches.getFirst());
    }

    public static Duration workerStaleAfter(PipelineOrchestratorConfig orchestratorConfig) {
        if (orchestratorConfig == null
            || orchestratorConfig.worker() == null
            || orchestratorConfig.worker().lifecycle() == null
            || orchestratorConfig.worker().lifecycle().staleAfter() == null) {
            return Duration.ofMinutes(2);
        }
        return orchestratorConfig.worker().lifecycle().staleAfter();
    }

    public static Path storageRoot(PipelineOrchestratorConfig orchestratorConfig) {
        String configured = orchestratorConfig == null
            || orchestratorConfig.releases() == null
            || orchestratorConfig.releases().storage() == null
                ? DEFAULT_RELEASE_STORAGE_ROOT
                : orchestratorConfig.releases().storage().root();
        if (configured == null || configured.isBlank()) {
            throw new IllegalStateException("pipeline.orchestrator.releases.storage.root must not be blank");
        }
        return Path.of(configured);
    }

    private Path storageRoot() {
        return storageRoot(orchestratorConfig);
    }
}
