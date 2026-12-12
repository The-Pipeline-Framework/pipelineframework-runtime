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

import java.util.Objects;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.pipelineframework.deployment.release.CredentialResolver;
import org.pipelineframework.deployment.release.ResolverProfile;
import org.pipelineframework.orchestrator.release.PipelineReleaseRecord;
import org.pipelineframework.orchestrator.release.PipelineReleaseRegistrar;

/**
 * Operation-scoped Release admission facade supporting caller-provided {@link ResolverProfile} and
 * {@link CredentialResolver} leases for hosted Coordinators.
 */
@ApplicationScoped
public class MavenPipelineReleaseRegistrar {

    @Inject
    PipelineReleaseRegistrar registrar;

    @Inject
    MavenReleaseClosureAdmissionResolver closureResolver;

    public MavenPipelineReleaseRegistrar() {
    }

    public MavenPipelineReleaseRegistrar(
        PipelineReleaseRegistrar registrar,
        MavenReleaseClosureAdmissionResolver closureResolver) {
        this.registrar = Objects.requireNonNull(registrar, "registrar");
        this.closureResolver = Objects.requireNonNull(closureResolver, "closureResolver");
    }

    public PipelineReleaseRecord validate(
        String tenantId,
        String pipelineId,
        String releaseDescriptorPath,
        long nowEpochMs) {
        return registrar().validate(tenantId, pipelineId, releaseDescriptorPath, nowEpochMs);
    }

    /** Uses a caller-owned operation resolver; keep its credential lease open through completion. */
    public PipelineReleaseRecord validate(
        String tenantId,
        String pipelineId,
        String releaseDescriptorPath,
        long nowEpochMs,
        ResolverProfile profile,
        CredentialResolver credentials) {
        Objects.requireNonNull(profile, "profile");
        Objects.requireNonNull(credentials, "credentials");
        MavenReleaseClosureAdmissionResolver resolver = resolver();
        return registrar().validateWithClosureResolver(
            tenantId,
            pipelineId,
            releaseDescriptorPath,
            nowEpochMs,
            (descriptorPath, descriptor, config) -> resolver.resolveWithProfile(
                descriptorPath, descriptor, profile, credentials));
    }

    public Uni<PipelineReleaseRecord> validateAsync(
        String tenantId,
        String pipelineId,
        String releaseDescriptorPath,
        long nowEpochMs) {
        return registrar().validateAsync(tenantId, pipelineId, releaseDescriptorPath, nowEpochMs);
    }

    /** Asynchronous operation-scoped validation; the caller retains the credential lease until termination. */
    public Uni<PipelineReleaseRecord> validateAsync(
        String tenantId,
        String pipelineId,
        String releaseDescriptorPath,
        long nowEpochMs,
        ResolverProfile profile,
        CredentialResolver credentials) {
        Objects.requireNonNull(profile, "profile");
        Objects.requireNonNull(credentials, "credentials");
        MavenReleaseClosureAdmissionResolver resolver = resolver();
        return registrar().validateAsyncWithClosureResolver(
            tenantId,
            pipelineId,
            releaseDescriptorPath,
            nowEpochMs,
            (descriptorPath, descriptor, config) -> resolver.resolveWithProfile(
                descriptorPath, descriptor, profile, credentials));
    }

    public void verify(PipelineReleaseRecord record) {
        registrar().verify(record);
    }

    private PipelineReleaseRegistrar registrar() {
        return registrar == null ? new PipelineReleaseRegistrar() : registrar;
    }

    private MavenReleaseClosureAdmissionResolver resolver() {
        return closureResolver == null ? new MavenReleaseClosureAdmissionResolver() : closureResolver;
    }
}
