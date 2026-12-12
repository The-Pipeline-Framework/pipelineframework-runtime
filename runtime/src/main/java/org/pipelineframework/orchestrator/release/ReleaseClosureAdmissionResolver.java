/*
 * Copyright (c) 2023-2026 Mariano Barcia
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
package org.pipelineframework.orchestrator.release;

import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;

/**
 * Optional SPI for resolving and verifying canonical remote (for example {@code maven:}) Release closures
 * during Coordinator admission. Provided by {@code org.pipelineframework:pipelineframework-runtime-release-resolver}.
 */
public interface ReleaseClosureAdmissionResolver {

    ResolvedReleaseClosure resolve(
        Path descriptorPath,
        PipelineReleaseDescriptor descriptor,
        PipelineOrchestratorConfig orchestratorConfig);

    record ResolvedReleaseArtifact(PipelineReleaseArtifactDescriptor descriptor, Path file) {
        public ResolvedReleaseArtifact {
            Objects.requireNonNull(descriptor, "descriptor");
            Objects.requireNonNull(file, "file");
        }
    }

    record ResolvedReleaseClosure(
        PipelineReleaseDescriptor descriptor,
        PipelineContractDescriptor contract,
        List<ResolvedReleaseArtifact> artifacts,
        AutoCloseable workspace
    ) implements AutoCloseable {
        public ResolvedReleaseClosure {
            Objects.requireNonNull(descriptor, "descriptor");
            Objects.requireNonNull(contract, "contract");
            artifacts = artifacts == null ? List.of() : List.copyOf(artifacts);
        }

        @Override
        public void close() throws Exception {
            if (workspace != null) {
                workspace.close();
            }
        }
    }
}
