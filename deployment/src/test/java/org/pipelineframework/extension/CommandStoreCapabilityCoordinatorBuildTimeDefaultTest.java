package org.pipelineframework.extension;

import java.util.Properties;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Isolated;
import org.pipelineframework.command.CommandEffectStoreConfig;
import org.pipelineframework.command.CommandStepSupport;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies that build-time-only {@code -Dpipeline.command.effect-store.provider=coordinator} propagates
 * into runtime configuration defaults so pinned REST workers do not fall back to {@code Provider.MEMORY}
 * and fail closed at startup.
 */
@Isolated
class CommandStoreCapabilityCoordinatorBuildTimeDefaultTest {
    @RegisterExtension
    static final QuarkusExtensionTest APPLICATION = new QuarkusExtensionTest()
        .withApplicationRoot(archive -> archive.addClass(Handler.class))
        .addBootstrapCustomizer(builder -> {
            Properties buildOnly = new Properties();
            buildOnly.setProperty("pipeline.command.effect-store.provider", "coordinator");
            builder.setBuildSystemProperties(buildOnly);
        })
        .overrideRuntimeConfigKey("pipeline.orchestrator.worker.authority.base-url", "https://coord.lambda-url.us-east-2.on.aws")
        .overrideRuntimeConfigKey("pipeline.orchestrator.worker.authority.worker-id", "worker-1")
        .overrideRuntimeConfigKey("pipeline.orchestrator.worker.authority.entry-id", "entry-1")
        .overrideRuntimeConfigKey("pipeline.orchestrator.worker.rest.shared-secret-ref", "env:WORKER_SECRET")
        .overrideConfigKey("quarkus.devservices.enabled", "false")
        .overrideConfigKey("quarkus.http.test-port", "0")
        .overrideConfigKey("quarkus.lambda.mock-event-server.test-port", "0");

    @Inject CommandEffectStoreConfig effectStoreConfig;
    @Inject CommandStepSupport commandStepSupport;

    @Test
    void buildTimeCoordinatorSelectionPropagatesToRuntimeDefaultAndAuthorizesCommandAuthority() {
        assertNull(System.getProperty("pipeline.command.effect-store.provider"));
        assertEquals(CommandEffectStoreConfig.Provider.COORDINATOR, effectStoreConfig.provider());
        assertTrue(commandStepSupport.supportsRemoteCommandAuthority());
        assertTrue(commandStepSupport.supportsCoordinatorCommandEffectAuthority());
    }

    public static class Handler implements com.amazonaws.services.lambda.runtime.RequestHandler<String, String> {
        public String handleRequest(String input, com.amazonaws.services.lambda.runtime.Context context) { return input; }
    }
}
