package org.pipelineframework.orchestrator.worker;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;

class PipelineWorkerRegistryTest {

    @Test
    void memoryRegistryRegistersHeartbeatsDrainsAndLists() {
        InMemoryPipelineWorkerRegistry registry = new InMemoryPipelineWorkerRegistry();
        PipelineWorkerRegistration registration = registration("worker-1", "rest", "sha256:release");

        PipelineWorkerRecord registered = registry.register(registration, 1_000L)
            .await().atMost(Duration.ofSeconds(2));
        assertEquals(PipelineWorkerState.HEALTHY, registered.state());

        PipelineWorkerRecord heartbeat = registry.heartbeat(
                "tenant-1",
                "org.example.restaurant",
                "worker-1",
                2_000L,
                Duration.ofSeconds(10))
            .await().atMost(Duration.ofSeconds(2))
            .orElseThrow();
        assertEquals(2_000L, heartbeat.lastHeartbeatAtEpochMs());

        PipelineWorkerRecord draining = registry.markDraining(
                "tenant-1",
                "org.example.restaurant",
                "worker-1",
                3_000L,
                Duration.ofSeconds(10))
            .await().atMost(Duration.ofSeconds(2))
            .orElseThrow();
        assertEquals(PipelineWorkerState.DRAINING, draining.state());

        List<PipelineWorkerRecord> listed = registry.list(
                "tenant-1",
                "org.example.restaurant",
                4_000L,
                Duration.ofSeconds(10))
            .await().atMost(Duration.ofSeconds(2));
        assertEquals(1, listed.size());
        assertEquals(PipelineWorkerState.DRAINING, listed.get(0).state());
    }

    @Test
    void memoryRegistryMarksWorkersStaleAfterHeartbeatTtl() {
        InMemoryPipelineWorkerRegistry registry = new InMemoryPipelineWorkerRegistry();
        registry.register(registration("worker-1", "local", "sha256:release"), 1_000L)
            .await().atMost(Duration.ofSeconds(2));

        List<PipelineWorkerRecord> listed = registry.list(
                "tenant-1",
                "org.example.restaurant",
                5_000L,
                Duration.ofSeconds(1))
            .await().atMost(Duration.ofSeconds(2));

        assertEquals(PipelineWorkerState.STALE, listed.get(0).state());
    }

    private static PipelineWorkerRegistration registration(
        String workerId,
        String protocol,
        String releaseVersion) {
        return new PipelineWorkerRegistration(
            "tenant-1",
            "org.example.restaurant",
            "sha256:contract",
            releaseVersion,
            workerId,
            protocol,
            "http://localhost",
            "restaurant-artifact",
            "sha256:artifact");
    }
}
