package org.pipelineframework.orchestrator;

import static org.junit.jupiter.api.Assertions.*;

import java.net.URI;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.Test;

class WorkerAuthorityResolverTest {

    @Test
    void resolvesGeneralizedAuthorityWithFallbackToAwaitAuthority() {
        var fromAwait = new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class).withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.worker.await-authority.base-url", "https://coord.lambda-url.us-east-2.on.aws")
            .withDefaultValue("pipeline.orchestrator.worker.await-authority.worker-id", "wrk-1")
            .withDefaultValue("pipeline.orchestrator.worker.await-authority.entry-id", "entry-1")
            .build().getConfigMapping(PipelineOrchestratorConfig.class);
        var resolvedAwait = WorkerAuthorityResolver.resolve(fromAwait);
        assertTrue(resolvedAwait.isComplete());
        assertEquals("https://coord.lambda-url.us-east-2.on.aws", resolvedAwait.baseUrl().orElseThrow());
        assertEquals("wrk-1", resolvedAwait.workerId().orElseThrow());
        assertEquals("entry-1", resolvedAwait.entryId().orElseThrow());

        var fromGeneral = new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class).withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.worker.authority.base-url", "https://coord2.lambda-url.us-east-2.on.aws")
            .withDefaultValue("pipeline.orchestrator.worker.authority.worker-id", "wrk-2")
            .withDefaultValue("pipeline.orchestrator.worker.authority.entry-id", "entry-2")
            .build().getConfigMapping(PipelineOrchestratorConfig.class);
        var resolvedGeneral = WorkerAuthorityResolver.resolve(fromGeneral);
        assertTrue(resolvedGeneral.isComplete());
        assertEquals("https://coord2.lambda-url.us-east-2.on.aws", resolvedGeneral.baseUrl().orElseThrow());
        assertEquals("wrk-2", resolvedGeneral.workerId().orElseThrow());
        assertEquals("entry-2", resolvedGeneral.entryId().orElseThrow());

        var matchingBoth = new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class).withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.worker.authority.base-url", "https://coord.lambda-url.us-east-2.on.aws")
            .withDefaultValue("pipeline.orchestrator.worker.await-authority.base-url", "https://coord.lambda-url.us-east-2.on.aws")
            .build().getConfigMapping(PipelineOrchestratorConfig.class);
        assertEquals("https://coord.lambda-url.us-east-2.on.aws",
            WorkerAuthorityResolver.resolve(matchingBoth).baseUrl().orElseThrow());

        var conflicting = new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class).withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.worker.authority.base-url", "https://coord-a.lambda-url.us-east-2.on.aws")
            .withDefaultValue("pipeline.orchestrator.worker.await-authority.base-url", "https://coord-b.lambda-url.us-east-2.on.aws")
            .build().getConfigMapping(PipelineOrchestratorConfig.class);
        assertThrows(IllegalArgumentException.class, () -> WorkerAuthorityResolver.resolve(conflicting));
    }

    @Test
    void enforcesHttpsOrExplicitLoopbackOriginWithoutPathOrQuery() {
        assertEquals(URI.create("https://coord.lambda-url.us-east-2.on.aws"),
            WorkerAuthorityResolver.requireOrigin(URI.create("https://coord.lambda-url.us-east-2.on.aws"), false));
        assertEquals(URI.create("http://127.0.0.1:8080"),
            WorkerAuthorityResolver.requireOrigin(URI.create("http://127.0.0.1:8080"), true));
        assertThrows(IllegalArgumentException.class,
            () -> WorkerAuthorityResolver.requireOrigin(URI.create("http://127.0.0.1:8080"), false));
        assertThrows(IllegalArgumentException.class,
            () -> WorkerAuthorityResolver.requireOrigin(URI.create("http://example.com"), true));
        assertThrows(IllegalArgumentException.class,
            () -> WorkerAuthorityResolver.requireOrigin(URI.create("https://coord.example.com/subpath"), false));
        assertThrows(IllegalArgumentException.class,
            () -> WorkerAuthorityResolver.requireOrigin(URI.create("https://coord.example.com?q=1"), false));
    }
}
