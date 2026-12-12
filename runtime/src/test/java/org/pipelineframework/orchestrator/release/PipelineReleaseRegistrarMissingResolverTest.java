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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import jakarta.enterprise.inject.Instance;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.orchestrator.LocalPipelineReleaseArtifactStore;
import org.pipelineframework.orchestrator.PipelineBundleCapabilities;
import org.pipelineframework.orchestrator.PipelineBundleStepDescriptor;

class PipelineReleaseRegistrarMissingResolverTest {

    @TempDir
    Path directory;

    @Test
    void failsClosedWhenMavenReleaseIsAdmittedWithoutReleaseResolverExtension() throws Exception {
        Path descriptor = writeDescriptor("maven:org.example:admission:zip:application:1.0.0", "sha256:" + "a".repeat(64));
        PipelineReleaseRegistrar registrar = new PipelineReleaseRegistrar();
        registrar.artifactStore = new LocalPipelineReleaseArtifactStore(directory.resolve("store"));

        IllegalStateException ex = assertThrows(
            IllegalStateException.class,
            () -> registrar.validate("tenant", "org.example.pipeline", descriptor.toString(), 1000L));
        assertTrue(ex.getMessage().contains("pipelineframework-runtime-release-resolver"), ex.getMessage());
        assertFalse(Files.exists(directory.resolve("store")), "nothing should be written when resolver is absent");
    }

    @Test
    @SuppressWarnings("unchecked")
    void failsClosedWhenMultipleClosureResolversArePresent() throws Exception {
        Path descriptor = writeDescriptor("maven:org.example:admission:zip:application:1.0.0", "sha256:" + "a".repeat(64));
        PipelineReleaseRegistrar registrar = new PipelineReleaseRegistrar();
        registrar.artifactStore = new LocalPipelineReleaseArtifactStore(directory.resolve("store"));
        Instance<ReleaseClosureAdmissionResolver> resolvers = mock(Instance.class);
        ReleaseClosureAdmissionResolver first = mock(ReleaseClosureAdmissionResolver.class);
        ReleaseClosureAdmissionResolver second = mock(ReleaseClosureAdmissionResolver.class);
        when(resolvers.iterator()).thenReturn(List.of(first, second).iterator());
        registrar.closureResolvers = resolvers;

        IllegalStateException ex = assertThrows(
            IllegalStateException.class,
            () -> registrar.validate("tenant", "org.example.pipeline", descriptor.toString(), 1000L));
        assertTrue(ex.getMessage().contains("Multiple ReleaseClosureAdmissionResolver providers"), ex.getMessage());
    }

    @Test
    void localFileReleaseAdmissionWorksWithoutMavenResolverExtension() throws Exception {
        Path jar = directory.resolve("app.jar");
        var contract = new PipelineContractDescriptor(
            1, "org.example.pipeline", "sha256:contract", "contract", "COMPUTE", "REST",
            "app", false, "monolith",
            List.of(new PipelineBundleStepDescriptor(0, "StepOne", "com.example.StepOne", "ONE_TO_ONE", "A", "B", "app", "app", null)),
            PipelineBundleCapabilities.defaults());
        try (var out = new JarOutputStream(Files.newOutputStream(jar))) {
            out.putNextEntry(new JarEntry(PipelineContractDescriptor.RESOURCE_PATH));
            out.write(PipelineJson.mapper().writeValueAsBytes(contract));
            out.closeEntry();
        }
        String digest = "sha256:" + HexFormat.of().formatHex(
            MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(jar)));
        Path descriptor = writeDescriptor(jar.toUri().toASCIIString(), digest);

        PipelineReleaseRegistrar registrar = new PipelineReleaseRegistrar();
        registrar.artifactStore = new LocalPipelineReleaseArtifactStore(directory.resolve("store"));

        PipelineReleaseRecord record = registrar.validate("tenant", "org.example.pipeline", descriptor.toString(), 1000L);
        assertEquals("org.example.pipeline", record.pipelineId());
        assertEquals(digest, record.primaryArtifactDigest());
        registrar.verify(record);
    }

    private Path writeDescriptor(String uri, String digest) throws Exception {
        var descriptor = new PipelineReleaseDescriptor(
            1,
            "org.example.pipeline",
            "sha256:contract",
            "1.0.0",
            "application",
            List.of(new PipelineReleaseArtifactDescriptor(
                "application", "jar", uri, digest, List.of("StepOne"), List.of("local", "rest", "grpc", "sqs"))));
        Path path = directory.resolve("pipeline-release.json");
        PipelineJson.mapper().writeValue(path.toFile(), descriptor);
        return path;
    }
}
