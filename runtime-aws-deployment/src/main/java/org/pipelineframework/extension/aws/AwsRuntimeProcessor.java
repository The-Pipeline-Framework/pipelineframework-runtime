package org.pipelineframework.extension.aws;

import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import org.pipelineframework.command.DynamoCommandEffectStore;
import org.pipelineframework.extension.DurableStoreCapabilityBuildItem;
import org.pipelineframework.orchestrator.release.PipelineReleaseRuntimeCapabilities;
import org.pipelineframework.query.DynamoQueryCaptureStore;

/**
 * Registers the optional AWS runtime extension feature and its durable store capabilities.
 */
public class AwsRuntimeProcessor {

    private static final String FEATURE = "pipelineframework-runtime-aws";

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem(FEATURE);
    }

    @BuildStep
    public void contributeDurableStores(BuildProducer<DurableStoreCapabilityBuildItem> producer) {
        producer.produce(new DurableStoreCapabilityBuildItem(
            DurableStoreCapabilityBuildItem.Kind.COMMAND_EFFECT,
            PipelineReleaseRuntimeCapabilities.COMMAND_EFFECT_DYNAMODB,
            "dynamo",
            DynamoCommandEffectStore.class.getName()));
        producer.produce(new DurableStoreCapabilityBuildItem(
            DurableStoreCapabilityBuildItem.Kind.QUERY_CAPTURE,
            PipelineReleaseRuntimeCapabilities.QUERY_CAPTURE_DYNAMODB,
            "dynamo",
            DynamoQueryCaptureStore.class.getName()));
    }
}
