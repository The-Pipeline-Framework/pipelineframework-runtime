package org.pipelineframework.orchestrator.release;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.orchestrator.LocalPipelineReleaseArtifactStore;
import org.pipelineframework.orchestrator.PipelineBundleCapabilities;
import org.pipelineframework.orchestrator.PipelineBundleStepDescriptor;

class PipelineReleaseRegistryTest {

    @TempDir
    Path tempDir;

    @Test
    void registrarValidatesJarReleaseAndStoresExecutableArtifact() throws Exception {
        PipelineContractDescriptor contract = contract();
        Path jar = jar(contract);
        Path descriptor = releaseDescriptor(jar, contract, "sha256:" + sha256(jar));
        PipelineReleaseRegistrar registrar = registrar();

        PipelineReleaseRecord record = registrar.validate(
            "tenant-1",
            "org.example.restaurant",
            descriptor.toString(),
            1000L);

        assertEquals("sha256:contract", record.releaseVersion());
        assertEquals("sha256:contract", record.contractVersion());
        assertEquals("restaurant", record.primaryArtifactId());
        assertEquals("sha256:" + sha256(jar), record.primaryArtifactDigest());
        assertTrue(Files.isRegularFile(Path.of(URI.create(record.primaryArtifactUri()))));
        registrar.verify(record);
    }

    @Test
    void registrarRejectsMismatchedArtifactDigest() throws Exception {
        PipelineContractDescriptor contract = contract();
        Path jar = jar(contract);
        Path descriptor = releaseDescriptor(jar, contract, "sha256:deadbeef");
        PipelineReleaseRegistrar registrar = registrar();

        assertThrows(IllegalArgumentException.class, () -> registrar.validate(
            "tenant-1",
            "org.example.restaurant",
            descriptor.toString(),
            1000L));
    }

    @Test
    void fileRegistryPersistsRegisteredAndActiveRelease() throws Exception {
        PipelineReleaseRecord record = releaseRecord();
        PipelineReleaseRegistry registry = new FileBackedPipelineReleaseRegistry(tempDir);

        registry.register(record).await().indefinitely();
        registry.activate("tenant-1", "org.example.restaurant", "sha256:contract", 2000L)
            .await().indefinitely();

        PipelineReleaseRegistry reloaded = new FileBackedPipelineReleaseRegistry(tempDir);
        PipelineReleaseRecord active = reloaded.active("tenant-1", "org.example.restaurant")
            .await().indefinitely()
            .orElseThrow();

        assertEquals("sha256:contract", active.releaseVersion());
        assertEquals(PipelineReleaseStatus.ACTIVE, active.status());
        assertEquals(2000L, active.activatedAtEpochMs());
    }

    @Test
    void localArtifactStoreRejectsRemoteArtifactUri() {
        LocalPipelineReleaseArtifactStore store = new LocalPipelineReleaseArtifactStore(tempDir);
        PipelineReleaseRecord record = withArtifactUri(releaseRecord(), "s3://bucket/releases/app.jar");

        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> store.verify(record));

        assertTrue(error.getMessage().contains("Unsupported release artifact URI scheme"));
    }

    @Test
    void memoryAndFileRegistriesRejectDuplicateReleaseWithDifferentImmutableMetadata() {
        PipelineReleaseRecord existing = releaseRecord();
        PipelineReleaseRecord conflicting = new PipelineReleaseRecord(
            existing.tenantId(),
            existing.pipelineId(),
            existing.contractVersion(),
            existing.releaseVersion(),
            existing.status(),
            existing.descriptor(),
            existing.primaryArtifactId(),
            "sha256:different-artifact",
            existing.primaryArtifactUri(),
            existing.primaryArtifactSizeBytes(),
            existing.primaryArtifactChecksum(),
            existing.contract(),
            existing.createdAtEpochMs(),
            existing.updatedAtEpochMs(),
            existing.activatedAtEpochMs());

        PipelineReleaseRegistry memory = new InMemoryPipelineReleaseRegistry();
        memory.register(existing).await().indefinitely();
        assertThrows(IllegalStateException.class, () -> memory.register(conflicting).await().indefinitely());

        PipelineReleaseRegistry file = new FileBackedPipelineReleaseRegistry(tempDir.resolve("file-registry"));
        file.register(existing).await().indefinitely();
        assertThrows(IllegalStateException.class, () -> file.register(conflicting).await().indefinitely());
    }

    private PipelineReleaseRegistrar registrar() {
        PipelineReleaseRegistrar registrar = new PipelineReleaseRegistrar();
        registrar.descriptorLoader = new PipelineReleaseDescriptorLoader();
        registrar.contractLoader = new PipelineContractDescriptorLoader();
        registrar.artifactStore = new LocalPipelineReleaseArtifactStore(tempDir.resolve("store"));
        return registrar;
    }

    private PipelineReleaseRecord releaseRecord() {
        PipelineContractDescriptor contract = contract();
        PipelineReleaseDescriptor descriptor = descriptor("/tmp/restaurant.jar", "sha256:artifact", contract);
        return new PipelineReleaseRecord(
            "tenant-1",
            "org.example.restaurant",
            "sha256:contract",
            "sha256:contract",
            PipelineReleaseStatus.REGISTERED,
            descriptor,
            "restaurant",
            "sha256:artifact",
            Path.of("/tmp/restaurant.jar").toUri().toString(),
            100L,
            "artifact",
            contract,
            1000L,
            1000L,
            0L);
    }

    private PipelineReleaseRecord withArtifactUri(PipelineReleaseRecord record, String artifactUri) {
        return new PipelineReleaseRecord(
            record.tenantId(),
            record.pipelineId(),
            record.contractVersion(),
            record.releaseVersion(),
            record.status(),
            record.descriptor(),
            record.primaryArtifactId(),
            record.primaryArtifactDigest(),
            artifactUri,
            record.primaryArtifactSizeBytes(),
            record.primaryArtifactChecksum(),
            record.contract(),
            record.createdAtEpochMs(),
            record.updatedAtEpochMs(),
            record.activatedAtEpochMs());
    }

    private Path releaseDescriptor(Path jar, PipelineContractDescriptor contract, String digest) throws Exception {
        Path descriptorPath = tempDir.resolve("pipeline-release.json");
        PipelineJson.mapper().writerWithDefaultPrettyPrinter()
            .writeValue(descriptorPath.toFile(), descriptor(jar.toUri().toString(), digest, contract));
        return descriptorPath;
    }

    private PipelineReleaseDescriptor descriptor(String uri, String digest, PipelineContractDescriptor contract) {
        return new PipelineReleaseDescriptor(
            PipelineReleaseDescriptor.CURRENT_SCHEMA_VERSION,
            contract.pipelineId(),
            contract.contractVersion(),
            contract.contractVersion(),
            "restaurant",
            List.of(new PipelineReleaseArtifactDescriptor(
                "restaurant",
                "jar",
                uri,
                digest,
                List.of("Validate"),
                List.of("local", "rest", "grpc", "sqs"))));
    }

    private Path jar(PipelineContractDescriptor contract) throws Exception {
        Path jar = tempDir.resolve("restaurant.jar");
        try (JarOutputStream output = new JarOutputStream(Files.newOutputStream(jar))) {
            output.putNextEntry(new JarEntry(PipelineContractDescriptor.RESOURCE_PATH));
            output.write(PipelineJson.mapper().writeValueAsBytes(contract));
            output.closeEntry();
        }
        return jar;
    }

    private PipelineContractDescriptor contract() {
        return new PipelineContractDescriptor(
            PipelineContractDescriptor.CURRENT_SCHEMA_VERSION,
            "org.example.restaurant",
            "sha256:contract",
            "contract",
            "COMPUTE",
            "REST",
            "monolith-svc",
            false,
            "monolith",
            List.of(new PipelineBundleStepDescriptor(
                0,
                "Validate",
                "service",
                "ONE_TO_ONE",
                String.class.getName(),
                "Output",
                "Runtime",
                "Client",
                null)),
            PipelineBundleCapabilities.defaults());
    }

    private String sha256(Path path) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        digest.update(Files.readAllBytes(path));
        return HexFormat.of().formatHex(digest.digest());
    }
}
