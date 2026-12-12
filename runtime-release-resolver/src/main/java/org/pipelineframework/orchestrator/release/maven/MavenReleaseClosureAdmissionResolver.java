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
package org.pipelineframework.orchestrator.release.maven;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import jakarta.enterprise.context.ApplicationScoped;
import org.pipelineframework.deployment.release.CredentialResolver;
import org.pipelineframework.deployment.release.MavenResolverConfiguration;
import org.pipelineframework.deployment.release.ReleaseVerifier;
import org.pipelineframework.deployment.release.ResolverProfile;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.PipelineReleaseRuntimeBeans;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptor;
import org.pipelineframework.orchestrator.release.ReleaseClosureAdmissionResolver;

/**
 * Resolves and verifies canonical {@code maven:} Release closures using {@code pipelineframework-release-resolver}.
 */
@ApplicationScoped
public class MavenReleaseClosureAdmissionResolver implements ReleaseClosureAdmissionResolver {

    @Override
    public ResolvedReleaseClosure resolve(
        Path descriptorPath,
        PipelineReleaseDescriptor descriptor,
        PipelineOrchestratorConfig orchestratorConfig) {
        return resolveWithProfile(
            descriptorPath,
            descriptor,
            resolverProfile(orchestratorConfig),
            CredentialResolver.NONE);
    }

    ResolvedReleaseClosure resolveWithProfile(
        Path descriptorPath,
        PipelineReleaseDescriptor descriptor,
        ResolverProfile profile,
        CredentialResolver credentials) {
        Objects.requireNonNull(descriptorPath, "descriptorPath");
        Objects.requireNonNull(descriptor, "descriptor");
        Objects.requireNonNull(profile, "profile");
        Objects.requireNonNull(credentials, "credentials");

        profile.maven().ifPresent(maven -> {
            Path settings = maven.settings();
            if (settings != null && (!Files.isRegularFile(settings) || !Files.isReadable(settings))) {
                throw new IllegalArgumentException("Configured Maven settings file must be readable");
            }
            if (maven.repositories().stream().anyMatch(uri -> uri.getUserInfo() != null)) {
                throw new IllegalArgumentException("Maven repository credentials must be configured through settings servers");
            }
        });

        Path workspace;
        try {
            workspace = Files.createTempDirectory("tpf-release-admission-");
        } catch (IOException e) {
            throw new IllegalStateException("Cannot create Release admission workspace", e);
        }

        AdmissionWorkspace admission = new AdmissionWorkspace(workspace);
        try {
            var verified = new ReleaseVerifier().verify(
                descriptorPath, admission.root().resolve("closure"), profile, credentials);
            var resolved = verified.resolved();
            List<ResolvedReleaseArtifact> artifacts = resolved.artifacts().stream()
                .map(artifact -> new ResolvedReleaseArtifact(artifact.descriptor(), artifact.file()))
                .toList();
            return new ResolvedReleaseClosure(resolved.descriptor(), resolved.contract(), artifacts, admission);
        } catch (IOException e) {
            closeQuietly(admission, e);
            // Resolver causes may contain repository URLs/settings details; keep the admin response generic.
            throw new IllegalArgumentException("Release closure could not be resolved or verified", e);
        } catch (RuntimeException | Error e) {
            closeQuietly(admission, e);
            throw e;
        }
    }

    static ResolverProfile resolverProfile(PipelineOrchestratorConfig orchestratorConfig) {
        var config = Optional.ofNullable(orchestratorConfig)
            .map(PipelineOrchestratorConfig::releases)
            .map(PipelineOrchestratorConfig.ReleasesConfig::resolver);
        Optional<Path> settings = config.flatMap(PipelineOrchestratorConfig.ReleaseResolverConfig::mavenSettings).map(Path::of);
        settings.filter(path -> !Files.isRegularFile(path) || !Files.isReadable(path)).ifPresent(path -> {
            throw new IllegalArgumentException("Configured Maven settings file must be readable");
        });
        Path localRepository = config.flatMap(PipelineOrchestratorConfig.ReleaseResolverConfig::mavenLocalRepository)
            .map(Path::of).orElseGet(() -> PipelineReleaseRuntimeBeans.storageRoot(orchestratorConfig).resolve("maven"));
        List<String> repositories = config.map(PipelineOrchestratorConfig.ReleaseResolverConfig::mavenRepositories)
            .orElseGet(() -> List.of("https://repo.maven.apache.org/maven2"));
        List<URI> locations;
        try {
            locations = repositories.stream().map(URI::create).toList();
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Configured Maven repository URI is invalid", e);
        }
        if (locations.stream().anyMatch(uri -> uri.getUserInfo() != null)) {
            throw new IllegalArgumentException("Maven repository credentials must be configured through settings servers");
        }
        // The public resolver uses a nullable settings Path to represent explicitly absent settings.
        return new ResolverProfile(true,
            Optional.of(new MavenResolverConfiguration(settings.orElse(null), localRepository, locations)), Optional.empty());
    }

    private static void closeQuietly(AdmissionWorkspace admission, Throwable primary) {
        try {
            admission.close();
        } catch (Throwable suppressed) {
            primary.addSuppressed(suppressed);
        }
    }

    private record AdmissionWorkspace(Path root) implements AutoCloseable {
        @Override
        public void close() {
            removeWorkspace(root);
        }
    }

    private static void removeWorkspace(Path workspace) {
        try (var paths = Files.walk(workspace)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Cannot remove Release admission workspace", e);
        }
    }
}
