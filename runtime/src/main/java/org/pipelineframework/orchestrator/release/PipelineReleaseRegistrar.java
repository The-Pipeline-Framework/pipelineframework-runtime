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

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.jar.JarFile;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import org.pipelineframework.orchestrator.LocalPipelineReleaseArtifactStore;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.PipelineReleaseArtifactStore;
import org.pipelineframework.orchestrator.PipelineReleaseRuntimeBeans;
import org.pipelineframework.orchestrator.PipelineReleaseStoredArtifact;

/**
 * Validates build-produced release descriptors before Coordinator registration.
 */
@ApplicationScoped
public class PipelineReleaseRegistrar {

    static final String MISSING_MAVEN_RESOLVER_MESSAGE =
        "Canonical maven: release admission requires org.pipelineframework:pipelineframework-runtime-release-resolver on the runtime classpath";

    private static final Set<String> SUPPORTED_KINDS = Set.of(
        "jar",
        "application-archive",
        "native-binary",
        "compiled-truth",
        "container-image",
        "lambda-zip",
        "lambda-image");

    private final PipelineReleaseDescriptorValidator releaseValidator = new PipelineReleaseDescriptorValidator();

    @Inject
    PipelineReleaseDescriptorLoader descriptorLoader;

    @Inject
    PipelineContractDescriptorLoader contractLoader;

    @Inject
    PipelineReleaseArtifactStore artifactStore;

    @Inject
    PipelineOrchestratorConfig orchestratorConfig;

    @Inject
    Instance<ReleaseClosureAdmissionResolver> closureResolvers;

    public PipelineReleaseRecord validate(
        String tenantId,
        String pipelineId,
        String releaseDescriptorPath,
        long nowEpochMs) {
        return validateWithClosureResolver(tenantId, pipelineId, releaseDescriptorPath, nowEpochMs, null);
    }

    public PipelineReleaseRecord validateWithClosureResolver(
        String tenantId,
        String pipelineId,
        String releaseDescriptorPath,
        long nowEpochMs,
        ReleaseClosureAdmissionResolver overrideResolver) {
        validateRequired("tenantId", tenantId);
        validateRequired("pipelineId", pipelineId);
        validateRequired("releaseDescriptorPath", releaseDescriptorPath);
        Path descriptorPath = Path.of(releaseDescriptorPath);
        if (!descriptorPath.isAbsolute()) {
            throw new IllegalArgumentException("releaseDescriptorPath must be absolute");
        }
        PipelineReleaseDescriptor descriptor = loader().load(descriptorPath);
        validateDescriptorIdentity(pipelineId, descriptor);
        ValidatedArtifact primary = descriptor.artifacts().stream().anyMatch(artifact -> artifact.uri().startsWith("maven:"))
            ? validateResolvedArtifacts(descriptorPath, descriptor, overrideResolver)
            : validateArtifacts(descriptor);
        PipelineContractDescriptor contract = primary.contract()
            .orElseThrow(() -> new IllegalArgumentException(
                "Compiled Truth artifact is missing " + PipelineContractDescriptor.RESOURCE_PATH));
        releaseValidator.validate(descriptor, contract);
        return new PipelineReleaseRecord(
            tenantId.trim(),
            pipelineId.trim(),
            descriptor.contractVersion(),
            descriptor.releaseVersion(),
            PipelineReleaseStatus.REGISTERED,
            descriptor,
            primary.artifactId(),
            primary.artifactDigest(),
            primary.artifactUri(),
            primary.artifactSizeBytes(),
            primary.artifactChecksum(),
            contract,
            nowEpochMs,
            nowEpochMs,
            0L);
    }

    public Uni<PipelineReleaseRecord> validateAsync(
        String tenantId,
        String pipelineId,
        String releaseDescriptorPath,
        long nowEpochMs) {
        return Uni.createFrom().item(() -> validate(tenantId, pipelineId, releaseDescriptorPath, nowEpochMs))
            .runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    public Uni<PipelineReleaseRecord> validateAsyncWithClosureResolver(
        String tenantId,
        String pipelineId,
        String releaseDescriptorPath,
        long nowEpochMs,
        ReleaseClosureAdmissionResolver overrideResolver) {
        return Uni.createFrom().item(() -> validateWithClosureResolver(
                tenantId, pipelineId, releaseDescriptorPath, nowEpochMs, overrideResolver))
            .runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    public void verify(PipelineReleaseRecord record) {
        if (record == null) {
            throw new IllegalArgumentException("Release record is required");
        }
        if (record.primaryArtifactUri() != null && !record.primaryArtifactUri().isBlank()) {
            artifactStore().verify(record);
        }
    }

    private void validateDescriptorIdentity(String expectedPipelineId, PipelineReleaseDescriptor descriptor) {
        releaseValidator.validate(descriptor);
        if (!expectedPipelineId.trim().equals(descriptor.pipelineId().trim())) {
            throw new IllegalArgumentException("Release descriptor pipelineId does not match request path");
        }
    }

    private ValidatedArtifact validateResolvedArtifacts(
        Path descriptorPath,
        PipelineReleaseDescriptor descriptor,
        ReleaseClosureAdmissionResolver overrideResolver) {
        // Keep legacy file/JAR admission intact. Canonical Maven closures use the optional
        // ReleaseClosureAdmissionResolver SPI, validating every artifact and embedded contract
        // before any storage writes.
        descriptor.artifacts().forEach(this::validateArtifactDescriptor);
        ReleaseClosureAdmissionResolver resolver = overrideResolver != null
            ? overrideResolver
            : resolveClosureAdmissionResolver();
        try (var resolved = resolver.resolve(descriptorPath, descriptor, orchestratorConfig)) {
            if (!descriptor.equals(resolved.descriptor())) {
                throw new IllegalArgumentException("Release descriptor changed during admission");
            }
            Optional<ValidatedArtifact> primary = Optional.empty();
            for (var artifact : resolved.artifacts()) {
                PipelineReleaseStoredArtifact stored = artifactStore().store(artifact.file());
                if (artifact.descriptor().artifactId().equals(descriptor.compiledTruthArtifactId())) {
                    primary = Optional.of(new ValidatedArtifact(
                        artifact.descriptor().artifactId(),
                        artifact.descriptor().digest(),
                        stored.artifactUri(),
                        stored.artifactSizeBytes(),
                        stored.artifactChecksum(),
                        Optional.of(resolved.contract())));
                }
            }
            return primary.orElseGet(ValidatedArtifact::empty);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot close Release admission workspace", e);
        }
    }

    private ReleaseClosureAdmissionResolver resolveClosureAdmissionResolver() {
        List<ReleaseClosureAdmissionResolver> discovered = new ArrayList<>();
        if (closureResolvers != null) {
            for (ReleaseClosureAdmissionResolver resolver : closureResolvers) {
                discovered.add(resolver);
            }
        } else {
            for (ReleaseClosureAdmissionResolver resolver : ServiceLoader.load(ReleaseClosureAdmissionResolver.class)) {
                discovered.add(resolver);
            }
        }
        if (discovered.isEmpty()) {
            throw new IllegalStateException(MISSING_MAVEN_RESOLVER_MESSAGE);
        }
        if (discovered.size() > 1) {
            throw new IllegalStateException(
                "Multiple ReleaseClosureAdmissionResolver providers found on classpath: "
                    + discovered.stream().map(p -> p.getClass().getName()).toList());
        }
        return discovered.getFirst();
    }

    private ValidatedArtifact validateArtifacts(PipelineReleaseDescriptor descriptor) {
        ValidatedArtifact primary = null;
        for (PipelineReleaseArtifactDescriptor artifact : descriptor.artifacts()) {
            validateArtifactDescriptor(artifact);
            ValidatedArtifact validated = switch (artifact.kind().toLowerCase(Locale.ROOT)) {
                case "jar" -> validateJarArtifact(descriptor, artifact);
                case "application-archive", "native-binary", "lambda-zip", "compiled-truth" ->
                    validateLocalFileArtifact(descriptor, artifact);
                case "container-image", "lambda-image" -> ValidatedArtifact.remote(artifact);
                default -> throw new IllegalArgumentException("Unsupported release artifact kind " + artifact.kind());
            };
            if (artifact.artifactId().equals(descriptor.compiledTruthArtifactId())) {
                primary = validated;
            }
        }
        return primary == null ? ValidatedArtifact.empty() : primary;
    }

    private void validateArtifactDescriptor(PipelineReleaseArtifactDescriptor artifact) {
        validateRequired("artifactId", artifact.artifactId());
        validateRequired("kind", artifact.kind());
        validateRequired("uri", artifact.uri());
        validateRequired("digest", artifact.digest());
        if (!SUPPORTED_KINDS.contains(artifact.kind().toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException("Unsupported release artifact kind " + artifact.kind());
        }
        if (!artifact.digest().startsWith("sha256:")) {
            throw new IllegalArgumentException("Release artifact digest must use sha256:<hex>");
        }
    }

    private ValidatedArtifact validateJarArtifact(
        PipelineReleaseDescriptor descriptor,
        PipelineReleaseArtifactDescriptor artifact) {
        Path artifactPath = readableLocalPath(artifact, "Release JAR artifact must point to a readable local file");
        String checksum = validateDigest(artifact, artifactPath);
        PipelineContractDescriptor contract = loadContractFromJar(artifactPath)
            .orElseThrow(() -> new IllegalArgumentException(
                "Release JAR artifact is missing " + PipelineContractDescriptor.RESOURCE_PATH));
        validateContractCompatibility(descriptor, contract);
        PipelineReleaseStoredArtifact stored = artifactStore().store(artifactPath);
        return new ValidatedArtifact(
            artifact.artifactId(),
            artifact.digest(),
            stored.artifactUri(),
            stored.artifactSizeBytes(),
            stored.artifactChecksum(),
            Optional.of(contract));
    }

    private ValidatedArtifact validateLocalFileArtifact(
        PipelineReleaseDescriptor descriptor,
        PipelineReleaseArtifactDescriptor artifact) {
        Path artifactPath = readableLocalPath(artifact, "Release local artifact must point to a readable file");
        validateDigest(artifact, artifactPath);
        Optional<PipelineContractDescriptor> contract = loadContractFromJar(artifactPath);
        contract.ifPresent(loaded -> validateContractCompatibility(descriptor, loaded));
        PipelineReleaseStoredArtifact stored = artifactStore().store(artifactPath);
        return new ValidatedArtifact(
            artifact.artifactId(),
            artifact.digest(),
            stored.artifactUri(),
            stored.artifactSizeBytes(),
            stored.artifactChecksum(),
            contract);
    }

    private Optional<PipelineContractDescriptor> loadContractFromJar(Path path) {
        try (JarFile jar = new JarFile(path.toFile())) {
            var entry = jar.getJarEntry(PipelineContractDescriptor.RESOURCE_PATH);
            if (entry == null) {
                return Optional.empty();
            }
            try (InputStream stream = jar.getInputStream(entry)) {
                return Optional.of(contractLoader().load(stream));
            }
        } catch (java.util.zip.ZipException e) {
            return Optional.empty();
        } catch (IllegalArgumentException | IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to inspect release artifact: " + e.getMessage(), e);
        }
    }

    private void validateContractCompatibility(
        PipelineReleaseDescriptor descriptor,
        PipelineContractDescriptor contract) {
        if (!descriptor.pipelineId().equals(contract.pipelineId())) {
            throw new IllegalArgumentException("Release artifact contract pipelineId does not match release descriptor");
        }
        if (!descriptor.contractVersion().equals(contract.contractVersion())) {
            throw new IllegalArgumentException("Release artifact contractVersion does not match release descriptor");
        }
    }

    private String validateDigest(PipelineReleaseArtifactDescriptor artifact, Path path) {
        String checksum = sha256(path);
        if (!artifact.digest().equals("sha256:" + checksum)) {
            throw new IllegalArgumentException("Release artifact digest does not match local file checksum");
        }
        return checksum;
    }

    private static Path readableLocalPath(PipelineReleaseArtifactDescriptor artifact, String message) {
        Path artifactPath = localPath(artifact.uri());
        if (!Files.isRegularFile(artifactPath) || !Files.isReadable(artifactPath)) {
            throw new IllegalArgumentException(message);
        }
        return artifactPath;
    }

    private static Path localPath(String uri) {
        if (uri.startsWith("file:")) {
            return Path.of(java.net.URI.create(uri)).toAbsolutePath().normalize();
        }
        return Path.of(uri).toAbsolutePath().normalize();
    }

    private static String sha256(Path path) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (InputStream stream = Files.newInputStream(path)) {
                byte[] buffer = new byte[8192];
                int read;
                while ((read = stream.read(buffer)) >= 0) {
                    if (read > 0) {
                        digest.update(buffer, 0, read);
                    }
                }
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 digest algorithm is unavailable", e);
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to compute artifact digest: " + e.getMessage(), e);
        }
    }

    private PipelineReleaseDescriptorLoader loader() {
        return descriptorLoader == null ? new PipelineReleaseDescriptorLoader() : descriptorLoader;
    }

    private PipelineContractDescriptorLoader contractLoader() {
        return contractLoader == null ? new PipelineContractDescriptorLoader() : contractLoader;
    }

    private PipelineReleaseArtifactStore artifactStore() {
        return artifactStore == null
            ? new LocalPipelineReleaseArtifactStore(PipelineReleaseRuntimeBeans.storageRoot(orchestratorConfig))
            : artifactStore;
    }

    private static void validateRequired(String name, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
    }

    private record ValidatedArtifact(
        String artifactId,
        String artifactDigest,
        String artifactUri,
        long artifactSizeBytes,
        String artifactChecksum,
        Optional<PipelineContractDescriptor> contract
    ) {
        static ValidatedArtifact remote(PipelineReleaseArtifactDescriptor artifact) {
            return new ValidatedArtifact(
                artifact.artifactId(),
                artifact.digest(),
                "",
                0L,
                "",
                Optional.empty());
        }

        static ValidatedArtifact empty() {
            return new ValidatedArtifact("", "", "", 0L, "", Optional.empty());
        }
    }
}
