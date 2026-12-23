package org.pipelineframework.orchestrator;

import java.net.URI;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Resolves worker-to-Coordinator authority coordinates from generalized
 * {@code pipeline.orchestrator.worker.authority.*} with fallback to
 * {@code pipeline.orchestrator.worker.await-authority.*}.
 */
public final class WorkerAuthorityResolver {
    private WorkerAuthorityResolver() {
    }

    public record ResolvedAuthority(
        Optional<String> baseUrl,
        Optional<String> workerId,
        Optional<String> entryId
    ) {
        public boolean hasBaseUrl() {
            return baseUrl.isPresent();
        }

        public boolean isComplete() {
            return baseUrl.isPresent() && workerId.isPresent() && entryId.isPresent();
        }
    }

    public static ResolvedAuthority resolve(PipelineOrchestratorConfig config) {
        return resolve(null, config);
    }

    public static ResolvedAuthority resolve(
        PipelineOrchestratorConfig.WorkerAwaitAuthorityConfig general,
        PipelineOrchestratorConfig config
    ) {
        PipelineOrchestratorConfig.WorkerAwaitAuthorityConfig await =
            config == null || config.worker() == null ? null : config.worker().awaitAuthority();
        return new ResolvedAuthority(
            merge(general == null ? Optional.empty() : general.baseUrl(),
                await == null ? Optional.empty() : await.baseUrl(),
                "base-url"),
            merge(general == null ? Optional.empty() : general.workerId(),
                await == null ? Optional.empty() : await.workerId(),
                "worker-id"),
            merge(general == null ? Optional.empty() : general.entryId(),
                await == null ? Optional.empty() : await.entryId(),
                "entry-id"));
    }

    /** Validates that a Coordinator origin is HTTPS or explicitly permitted loopback HTTP with no path/query. */
    public static URI requireOrigin(URI uri, boolean allowLoopbackHttp) {
        Objects.requireNonNull(uri, "Coordinator origin");
        boolean loopback = Set.of("127.0.0.1", "::1", "[::1]")
            .contains(Optional.ofNullable(uri.getHost()).orElse(""));
        if (!("https".equalsIgnoreCase(uri.getScheme())
            || "http".equalsIgnoreCase(uri.getScheme()) && loopback && allowLoopbackHttp)
            || uri.getHost() == null || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null
            || !uri.getPath().isEmpty() && !uri.getPath().equals("/")) {
            throw new IllegalArgumentException("Coordinator must be a trusted HTTPS origin or enabled loopback HTTP origin");
        }
        return uri;
    }

    private static Optional<String> merge(Optional<String> primary, Optional<String> fallback, String field) {
        Optional<String> normalizedPrimary = normalize(primary);
        Optional<String> normalizedFallback = normalize(fallback);
        if (normalizedPrimary.isPresent() && normalizedFallback.isPresent()
            && !normalizedPrimary.orElseThrow().equals(normalizedFallback.orElseThrow())) {
            throw new IllegalArgumentException(
                "Conflicting worker authority and await-authority values configured for " + field);
        }
        return normalizedPrimary.isPresent() ? normalizedPrimary : normalizedFallback;
    }

    private static Optional<String> normalize(Optional<String> value) {
        if (value == null || value.isEmpty()) {
            return Optional.empty();
        }
        String trimmed = value.orElseThrow().trim();
        return trimmed.isEmpty() ? Optional.empty() : Optional.of(trimmed);
    }
}
