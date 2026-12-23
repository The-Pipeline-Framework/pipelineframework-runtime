package org.pipelineframework.orchestrator;

import static org.junit.jupiter.api.Assertions.*;

import java.net.URI;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.Test;

class WorkerAuthorityResolverTest {

    @Test
    void resolvesGeneralizedAuthorityWithFallbackToAwaitAuthority() {
        SmallRyeConfig awaitCfg = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withMapping(WorkerAuthorityConfig.class)
            .withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.worker.await-authority.base-url", "https://coord.lambda-url.us-east-2.on.aws")
            .withDefaultValue("pipeline.orchestrator.worker.await-authority.worker-id", "wrk-1")
            .withDefaultValue("pipeline.orchestrator.worker.await-authority.entry-id", "entry-1")
            .build();
        var resolvedAwait = WorkerAuthorityResolver.resolve(
            awaitCfg.getConfigMapping(WorkerAuthorityConfig.class),
            awaitCfg.getConfigMapping(PipelineOrchestratorConfig.class));
        assertTrue(resolvedAwait.isComplete());
        assertEquals("https://coord.lambda-url.us-east-2.on.aws", resolvedAwait.baseUrl().orElseThrow());
        assertEquals("wrk-1", resolvedAwait.workerId().orElseThrow());
        assertEquals("entry-1", resolvedAwait.entryId().orElseThrow());

        SmallRyeConfig generalCfg = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withMapping(WorkerAuthorityConfig.class)
            .withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.worker.authority.base-url", "https://coord2.lambda-url.us-east-2.on.aws")
            .withDefaultValue("pipeline.orchestrator.worker.authority.worker-id", "wrk-2")
            .withDefaultValue("pipeline.orchestrator.worker.authority.entry-id", "entry-2")
            .build();
        var resolvedGeneral = WorkerAuthorityResolver.resolve(
            generalCfg.getConfigMapping(WorkerAuthorityConfig.class),
            generalCfg.getConfigMapping(PipelineOrchestratorConfig.class));
        assertTrue(resolvedGeneral.isComplete());
        assertEquals("https://coord2.lambda-url.us-east-2.on.aws", resolvedGeneral.baseUrl().orElseThrow());
        assertEquals("wrk-2", resolvedGeneral.workerId().orElseThrow());
        assertEquals("entry-2", resolvedGeneral.entryId().orElseThrow());

        SmallRyeConfig matchingBoth = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withMapping(WorkerAuthorityConfig.class)
            .withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.worker.authority.base-url", "https://coord.lambda-url.us-east-2.on.aws")
            .withDefaultValue("pipeline.orchestrator.worker.await-authority.base-url", "https://coord.lambda-url.us-east-2.on.aws")
            .build();
        assertEquals("https://coord.lambda-url.us-east-2.on.aws",
            WorkerAuthorityResolver.resolve(
                matchingBoth.getConfigMapping(WorkerAuthorityConfig.class),
                matchingBoth.getConfigMapping(PipelineOrchestratorConfig.class)).baseUrl().orElseThrow());

        SmallRyeConfig conflicting = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withMapping(WorkerAuthorityConfig.class)
            .withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.worker.authority.base-url", "https://coord-a.lambda-url.us-east-2.on.aws")
            .withDefaultValue("pipeline.orchestrator.worker.await-authority.base-url", "https://coord-b.lambda-url.us-east-2.on.aws")
            .build();
        assertThrows(IllegalArgumentException.class, () -> WorkerAuthorityResolver.resolve(
            conflicting.getConfigMapping(WorkerAuthorityConfig.class),
            conflicting.getConfigMapping(PipelineOrchestratorConfig.class)));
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
