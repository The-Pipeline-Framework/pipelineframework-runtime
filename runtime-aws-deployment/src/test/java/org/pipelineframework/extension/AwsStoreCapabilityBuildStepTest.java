package org.pipelineframework.extension;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.pipelineframework.command.DynamoCommandEffectStore;
import org.pipelineframework.extension.aws.AwsRuntimeProcessor;
import org.pipelineframework.orchestrator.release.PipelineReleaseRuntimeCapabilities;
import org.pipelineframework.query.DynamoQueryCaptureStore;

class AwsStoreCapabilityBuildStepTest {

    @Test
    void awsProcessorContributesDynamoCommandAndQueryCapabilities() {
        List<DurableStoreCapabilityBuildItem> contributed = new ArrayList<>();
        new AwsRuntimeProcessor().contributeDurableStores(contributed::add);

        var facts = CommandStoreCapabilityBuildStep.facts(
            List.of(DynamoCommandEffectStore.class.getName()),
            List.of(DynamoQueryCaptureStore.class.getName()),
            contributed);

        assertEquals("dynamo",
            facts.requireRecoverable(PipelineReleaseRuntimeCapabilities.COMMAND_EFFECT_DYNAMODB).provider());
        assertEquals(List.of(DynamoQueryCaptureStore.class.getName()),
            facts.requireRecoverable(PipelineReleaseRuntimeCapabilities.QUERY_CAPTURE_DYNAMODB).selectedBeans());
    }
}
