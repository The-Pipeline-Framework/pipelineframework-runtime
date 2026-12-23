package org.pipelineframework.extension;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Isolated;
import org.pipelineframework.command.CommandEffectStore;
import org.pipelineframework.command.RestCommandEffectStore;
import org.pipelineframework.orchestrator.release.PipelineReleaseRuntimeCapabilities;
import static org.junit.jupiter.api.Assertions.*;

/** Checks emitted facts for Coordinator-brokered CommandEffectStore with zero AWS runtime dependency. */
@Isolated
class CommandStoreCapabilityCoordinatorAugmentationTest {
    @RegisterExtension
    static final QuarkusExtensionTest APPLICATION = new QuarkusExtensionTest()
        .withApplicationRoot(archive -> archive.addClass(Handler.class))
        .overrideConfigKey("pipeline.command.effect-store.provider", "coordinator")
        .overrideConfigKey("quarkus.devservices.enabled", "false")
        .overrideConfigKey("quarkus.http.test-port", "0")
        .overrideConfigKey("quarkus.lambda.mock-event-server.test-port", "0");

    @Inject Instance<CommandEffectStore> stores;

    @Test
    void generatedCoordinatorFactsAuthorizeCoordinatorRecoveryWithoutDynamoDb() throws Exception {
        assertTrue(stores.get() instanceof RestCommandEffectStore);
        try (var input = Thread.currentThread().getContextClassLoader()
                .getResourceAsStream(PipelineReleaseRuntimeCapabilities.RESOURCE_PATH)) {
            assertNotNull(input);
            var facts = PipelineReleaseRuntimeCapabilities.parse(input.readAllBytes());
            var selected = facts.requireRecoverable(PipelineReleaseRuntimeCapabilities.COMMAND_EFFECT_COORDINATOR);
            assertEquals("coordinator", selected.provider());
            assertEquals(java.util.List.of(RestCommandEffectStore.class.getName()), selected.selectedBeans());
            assertTrue(selected.recoverySupported());
            assertThrows(IllegalArgumentException.class,
                () -> facts.requireRecoverable(PipelineReleaseRuntimeCapabilities.COMMAND_EFFECT_DYNAMODB));
        }
    }

    public static class Handler implements com.amazonaws.services.lambda.runtime.RequestHandler<String, String> {
        public String handleRequest(String input, com.amazonaws.services.lambda.runtime.Context context) { return input; }
    }
}
