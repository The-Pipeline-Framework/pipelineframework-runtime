package org.pipelineframework.extension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.util.Set;
import io.quarkus.arc.deployment.UnremovableBeanBuildItem;
import org.jboss.jandex.DotName;
import org.junit.jupiter.api.Test;
import org.pipelineframework.command.CommandEffectStoreConfig;
import org.pipelineframework.orchestrator.PolyglotRuntimeConfig;
import org.pipelineframework.orchestrator.WorkerAuthorityConfig;
import org.pipelineframework.query.QueryCaptureStoreConfig;

class PipelineFrameworkProcessorTest {
    private final PipelineFrameworkProcessor processor = new PipelineFrameworkProcessor();

    @Test
    void registersQueryCaptureAndCommandEffectConfigurationIndependentlyOfSelectedStoreBeans() {
        UnremovableBeanBuildItem item = processor.keepConfigMappingsUnremovable();
        assertNotNull(item);
        assertEquals(
            Set.of(
                DotName.createSimple(QueryCaptureStoreConfig.class),
                DotName.createSimple(CommandEffectStoreConfig.class),
                DotName.createSimple(PolyglotRuntimeConfig.class),
                DotName.createSimple(WorkerAuthorityConfig.class)),
            item.getClassNames());
        // Verify Quarkus 4 config-mapping discovery sees the annotations on the indexed runtime module
        assertEquals("pipeline.query.capture-store",
            QueryCaptureStoreConfig.class.getAnnotation(io.smallrye.config.ConfigMapping.class).prefix());
        assertEquals("pipeline.command.effect-store",
            CommandEffectStoreConfig.class.getAnnotation(io.smallrye.config.ConfigMapping.class).prefix());
        assertEquals("pipeline.polyglot",
            PolyglotRuntimeConfig.class.getAnnotation(io.smallrye.config.ConfigMapping.class).prefix());
        assertEquals("pipeline.orchestrator.worker.authority",
            WorkerAuthorityConfig.class.getAnnotation(io.smallrye.config.ConfigMapping.class).prefix());
    }

    @Test
    void registersQuarkus4GracefulShutdownListener() {
        var shutdownItem = processor.pipelineShutdownListener();
        assertNotNull(shutdownItem);
        assertNotNull(shutdownItem.getShutdownListener());
        assertEquals(
            org.pipelineframework.runtime.PipelineShutdownListener.class,
            shutdownItem.getShutdownListener().getClass());
    }
}
