/*
 * Copyright (c) 2023-2025 Mariano Barcia
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.pipelineframework.extension;

import io.quarkus.arc.deployment.UnremovableBeanBuildItem;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.IndexDependencyBuildItem;
import io.quarkus.deployment.builditem.RunTimeConfigurationDefaultBuildItem;
import io.quarkus.deployment.builditem.ShutdownListenerBuildItem;
import org.eclipse.microprofile.config.ConfigProvider;
import org.pipelineframework.command.CommandEffectStoreConfig;
import org.pipelineframework.command.RestCommandEffectStore;
import org.pipelineframework.orchestrator.PolyglotRuntimeConfig;
import org.pipelineframework.orchestrator.WorkerAuthorityConfig;
import org.pipelineframework.orchestrator.release.PipelineReleaseRuntimeCapabilities;
import org.pipelineframework.query.QueryCaptureStoreConfig;
import org.pipelineframework.runtime.PipelineShutdownListener;

/**
 * The main Quarkus extension processor for the Pipeline Framework.
 */
public class PipelineFrameworkProcessor {

    private static final String FEATURE_NAME = "pipelineframework";
    private static final String COMMAND_EFFECT_PROVIDER_KEY = "pipeline.command.effect-store.provider";

    /**
     * Default constructor for PipelineFrameworkProcessor.
     */
    public PipelineFrameworkProcessor() {
    }

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem(FEATURE_NAME);
    }

    @BuildStep
    IndexDependencyBuildItem indexDependency() {
        return new IndexDependencyBuildItem("org.pipelineframework", "pipelineframework");
    }

    @BuildStep
    ShutdownListenerBuildItem pipelineShutdownListener() {
        return new ShutdownListenerBuildItem(new PipelineShutdownListener());
    }

    @BuildStep
    UnremovableBeanBuildItem keepConfigMappingsUnremovable() {
        return UnremovableBeanBuildItem.beanTypes(
            QueryCaptureStoreConfig.class,
            CommandEffectStoreConfig.class,
            PolyglotRuntimeConfig.class,
            WorkerAuthorityConfig.class);
    }

    @BuildStep
    void contributeCoordinatorDurableStore(BuildProducer<DurableStoreCapabilityBuildItem> producer) {
        producer.produce(new DurableStoreCapabilityBuildItem(
            DurableStoreCapabilityBuildItem.Kind.COMMAND_EFFECT,
            PipelineReleaseRuntimeCapabilities.COMMAND_EFFECT_COORDINATOR,
            "coordinator",
            RestCommandEffectStore.class.getName()));
    }

    @BuildStep
    void defaultCoordinatorRuntimeProvider(BuildProducer<RunTimeConfigurationDefaultBuildItem> runtimeDefaults) {
        boolean coordinatorSelectedAtBuildTime = ConfigProvider.getConfig()
            .getOptionalValue(COMMAND_EFFECT_PROVIDER_KEY, String.class)
            .map(String::trim)
            .filter("coordinator"::equals)
            .isPresent();
        if (coordinatorSelectedAtBuildTime) {
            runtimeDefaults.produce(new RunTimeConfigurationDefaultBuildItem(COMMAND_EFFECT_PROVIDER_KEY, "coordinator"));
        }
    }
}
