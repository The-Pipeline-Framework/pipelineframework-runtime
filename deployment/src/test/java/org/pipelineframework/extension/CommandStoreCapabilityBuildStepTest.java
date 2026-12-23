package org.pipelineframework.extension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;

import io.quarkus.arc.processor.BeanInfo;
import org.jboss.jandex.ClassType;
import org.jboss.jandex.DotName;
import org.junit.jupiter.api.Test;
import org.pipelineframework.command.CommandEffectStore;
import org.pipelineframework.command.InMemoryCommandEffectStore;
import org.pipelineframework.orchestrator.release.PipelineReleaseRuntimeCapabilities;
import org.pipelineframework.query.InMemoryQueryCaptureStore;

class CommandStoreCapabilityBuildStepTest {

    private static final String DYNAMO_COMMAND = "org.pipelineframework.command.DynamoCommandEffectStore";
    private static final String DYNAMO_QUERY = "org.pipelineframework.query.DynamoQueryCaptureStore";

    private static List<DurableStoreCapabilityBuildItem> dynamoProviders() {
        return List.of(
            new DurableStoreCapabilityBuildItem(
                DurableStoreCapabilityBuildItem.Kind.COMMAND_EFFECT,
                PipelineReleaseRuntimeCapabilities.COMMAND_EFFECT_DYNAMODB,
                "dynamo",
                DYNAMO_COMMAND),
            new DurableStoreCapabilityBuildItem(
                DurableStoreCapabilityBuildItem.Kind.QUERY_CAPTURE,
                PipelineReleaseRuntimeCapabilities.QUERY_CAPTURE_DYNAMODB,
                "dynamo",
                DYNAMO_QUERY));
    }

    @Test
    void producerMetadataMustNameAConcreteSupportedStore() {
        var producer = mock(BeanInfo.class);
        when(producer.isProducer()).thenReturn(true);
        // Even a producer declared on a concrete class must not advertise its unknown interface return as durable.
        when(producer.getBeanClass()).thenReturn(DotName.createSimple(DYNAMO_COMMAND));
        when(producer.getProviderType()).thenReturn(ClassType.create(CommandEffectStore.class));
        String unknown = CommandStoreCapabilityBuildStep.selectedType(producer);
        assertEquals(CommandEffectStore.class.getName(), unknown);
        assertThrows(IllegalArgumentException.class,
            () -> CommandStoreCapabilityBuildStep.facts(List.of(unknown), List.of(), dynamoProviders())
                .requireRecoverable(PipelineReleaseRuntimeCapabilities.COMMAND_EFFECT_DYNAMODB));
        when(producer.getProviderType()).thenReturn(ClassType.create(DotName.createSimple(DYNAMO_COMMAND)));
        assertEquals(DYNAMO_COMMAND, CommandStoreCapabilityBuildStep.selectedType(producer));
    }

    @Test
    void exportsOnlyExactlySelectedDurableStore() throws Exception {
        String capability = PipelineReleaseRuntimeCapabilities.COMMAND_EFFECT_DYNAMODB;
        var providers = dynamoProviders();
        var durable = CommandStoreCapabilityBuildStep.facts(List.of(DYNAMO_COMMAND), List.of(), providers);
        assertEquals("dynamo",
            PipelineReleaseRuntimeCapabilities.parse(durable.encode()).requireRecoverable(capability).provider());
        // Without a contributed durable provider, even the class name fails closed.
        assertThrows(IllegalArgumentException.class,
            () -> CommandStoreCapabilityBuildStep.facts(List.of(DYNAMO_COMMAND), List.of())
                .requireRecoverable(capability));
        for (var beans : List.of(List.<String>of(), List.of(InMemoryCommandEffectStore.class.getName()),
            List.of(InMemoryCommandEffectStore.class.getName(), DYNAMO_COMMAND))) {
            assertThrows(IllegalArgumentException.class,
                () -> CommandStoreCapabilityBuildStep.facts(beans, List.of(), providers)
                    .requireRecoverable(capability));
        }
    }

    @Test
    void queryFactsRequireExactlyOneSelectedDynamoCaptureStore() throws Exception {
        String capability = PipelineReleaseRuntimeCapabilities.QUERY_CAPTURE_DYNAMODB;
        var providers = dynamoProviders();
        String memory = InMemoryQueryCaptureStore.class.getName();
        var durable = CommandStoreCapabilityBuildStep.facts(List.of(), List.of(DYNAMO_QUERY), providers);
        assertEquals(List.of(DYNAMO_QUERY),
            PipelineReleaseRuntimeCapabilities.parse(durable.encode()).requireRecoverable(capability).selectedBeans());
        for (var beans : List.of(List.<String>of(), List.of(memory), List.of(memory, DYNAMO_QUERY))) {
            assertThrows(IllegalArgumentException.class,
                () -> CommandStoreCapabilityBuildStep.facts(List.of(), beans, providers)
                    .requireRecoverable(capability));
        }
    }

    @Test
    void coordinatorCommandEffectStorePublishesRecoverableCoordinatorCapability() throws Exception {
        String coordinatorBean = "org.pipelineframework.command.RestCommandEffectStore";
        String coordinatorCap = PipelineReleaseRuntimeCapabilities.COMMAND_EFFECT_COORDINATOR;
        var providers = List.of(
            new DurableStoreCapabilityBuildItem(
                DurableStoreCapabilityBuildItem.Kind.COMMAND_EFFECT,
                coordinatorCap,
                "coordinator",
                coordinatorBean),
            new DurableStoreCapabilityBuildItem(
                DurableStoreCapabilityBuildItem.Kind.COMMAND_EFFECT,
                PipelineReleaseRuntimeCapabilities.COMMAND_EFFECT_DYNAMODB,
                "dynamo",
                DYNAMO_COMMAND));
        var durable = CommandStoreCapabilityBuildStep.facts(List.of(coordinatorBean), List.of(), providers);
        var parsed = PipelineReleaseRuntimeCapabilities.parse(durable.encode());
        assertEquals("coordinator", parsed.requireRecoverable(coordinatorCap).provider());
        assertEquals(List.of(coordinatorBean), parsed.requireRecoverable(coordinatorCap).selectedBeans());
        assertThrows(IllegalArgumentException.class,
            () -> parsed.requireRecoverable(PipelineReleaseRuntimeCapabilities.COMMAND_EFFECT_DYNAMODB));
    }
}
