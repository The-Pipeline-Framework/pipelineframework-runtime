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

package org.pipelineframework.telemetry;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jboss.logging.Logger;
import io.quarkus.arc.Unremovable;
import org.pipelineframework.config.pipeline.PipelineJson;

/**
 * Built-in replay exporter that writes replay JSON to a configured file.
 */
@ApplicationScoped
@Unremovable
public class FilePipelineReplayExporter implements PipelineReplayExporter, AutoCloseable {

    private static final Logger LOG = Logger.getLogger(FilePipelineReplayExporter.class);
    private static final String REPLAY_FILE_PATH_KEY = "pipeline.telemetry.replay.file.path";
    private static final int MAX_CONTROL_EVENTS_PER_FRAGMENT = 512;
    private static final int MAX_FAILED_CONTROL_FRAGMENTS = 16;

    private final Path configuredOutputFile;
    private final ConcurrentMap<String, RunState> runStates = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, RunState> controlRunStates = new ConcurrentHashMap<>();
    private final List<RunState> failedControlFragments = Collections.synchronizedList(new ArrayList<>());
    private final ConcurrentMap<String, AtomicLong> controlSequences = new ConcurrentHashMap<>();
    private Optional<ScheduledExecutorService> controlFlushExecutor = Optional.empty();
    private final AtomicBoolean controlSingleFileWarningLogged = new AtomicBoolean();
    private boolean closed;

    public FilePipelineReplayExporter() {
        this(resolveConfiguredOutputFile());
    }

    public FilePipelineReplayExporter(Path configuredOutputFile) {
        this.configuredOutputFile = configuredOutputFile == null ? null : configuredOutputFile.toAbsolutePath().normalize();
    }

    @Override
    public void runStarted(
        String runId,
        String pipeline,
        Instant startedAt,
        PipelineReplayRunParameters runParameters,
        PipelineReplayTopology topology
    ) {
        if (runId == null || runId.isBlank()) {
            return;
        }
        runStates.put(
            runId,
            new RunState(
                resolveOutputFileForRun(pipeline, startedAt),
                pipeline,
                startedAt,
                topology,
                runParameters));
    }

    @Override
    public void emit(String runId, PipelineExecutionEvent event) {
        if (runId == null || runId.isBlank() || event == null) {
            return;
        }
        RunState runState = runStates.get(runId);
        if (runState != null) {
            runState.events().add(event);
        }
    }

    @Override
    public void emitControlEvent(
        String pipeline,
        Instant occurredAt,
        PipelineReplayTopology topology,
        PipelineExecutionEvent event) {
        if (configuredOutputFile == null || event == null || topology == null) {
            return;
        }
        if (!isDirectoryMode(configuredOutputFile)) {
            if (controlSingleFileWarningLogged.compareAndSet(false, true)) {
                LOG.warn("Replay control-plane events require directory-mode replay output; skipping await lifecycle events.");
            }
            return;
        }
        if (!startControlFlushIfNeeded()) {
            return;
        }
        Instant eventInstant = occurredAt == null ? Instant.now() : occurredAt;
        String resolvedPipeline = pipeline == null || pipeline.isBlank() ? topology.pipeline() : pipeline;
        String controlKey = sanitizeFileToken(resolvedPipeline == null ? "pipeline" : resolvedPipeline);
        controlRunStates.compute(controlKey, (ignored, previous) -> {
            long sequence = controlSequences.computeIfAbsent(controlKey, key -> new AtomicLong())
                .incrementAndGet();
            RunState runState = previous;
            if (runState == null || runState.events().size() == MAX_CONTROL_EVENTS_PER_FRAGMENT) {
                if (runState != null && runState.persistedEventCount() < MAX_CONTROL_EVENTS_PER_FRAGMENT
                        && !writeDocument(runState)) {
                    retainFailedFragment(runState);
                }
                runState = new RunState(
                    resolveControlOutputFile(resolvedPipeline, eventInstant, sequence),
                    resolvedPipeline,
                    eventInstant,
                    topology,
                    null);
            }
            runState.pipeline(resolvedPipeline);
            runState.topology(topology);
            runState.status("completed");
            runState.durationMs(Math.max(0L, Duration.between(runState.startedAt(), eventInstant).toMillis()));
            runState.addEvent(relativeControlEvent(runState, event, eventInstant, sequence));
            int eventCount = runState.events().size();
            if (eventCount == 1 || eventCount == MAX_CONTROL_EVENTS_PER_FRAGMENT) {
                writeDocument(runState);
            }
            return runState;
        });
    }

    @Override
    public void runCompleted(
        String runId,
        String pipeline,
        Instant startedAt,
        long durationMs,
        PipelineReplayTopology topology) {
        finalizeRun(runId, pipeline, startedAt, durationMs, topology, "completed", null, null);
    }

    @Override
    public void runFailed(
        String runId,
        String pipeline,
        Instant startedAt,
        long durationMs,
        PipelineReplayTopology topology,
        Throwable failure) {
        finalizeRun(
            runId,
            pipeline,
            startedAt,
            durationMs,
            topology,
            "failed",
            failure == null ? null : failure.getClass().getName(),
            failure == null ? null : failure.getMessage());
    }

    @Override
    @PreDestroy
    public void close() {
        Optional<ScheduledExecutorService> executorToStop;
        synchronized (this) {
            closed = true;
            executorToStop = controlFlushExecutor;
            controlFlushExecutor = Optional.empty();
        }
        executorToStop.ifPresent(executor -> {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException interrupted) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        });
        for (Map.Entry<String, RunState> entry : runStates.entrySet()) {
            RunState runState = entry.getValue();
            if (runState.durationMs() == null && runState.startedAt() != null) {
                runState.durationMs(Math.max(0L, java.time.Duration.between(runState.startedAt(), Instant.now()).toMillis()));
                if (runState.status() == null || "running".equals(runState.status())) {
                    runState.status("failed");
                }
            }
            writeDocument(runState);
        }
        flushControlFragments();
        synchronized (failedControlFragments) {
            failedControlFragments.removeIf(this::writeDocument);
        }
    }

    synchronized boolean controlFlushScheduled() {
        return controlFlushExecutor.isPresent();
    }

    private synchronized boolean startControlFlushIfNeeded() {
        if (closed) {
            return false;
        }
        if (controlFlushExecutor.isPresent()) {
            return true;
        }
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "tpf-replay-control-flush");
            thread.setDaemon(true);
            return thread;
        });
        executor.scheduleWithFixedDelay(() -> {
            try {
                flushControlFragments();
            } catch (RuntimeException failure) {
                LOG.warn("Failed to flush replay control fragments; will retry on the next interval.", failure);
            }
        }, 1, 1, TimeUnit.SECONDS);
        controlFlushExecutor = Optional.of(executor);
        return true;
    }

    private void retainFailedFragment(RunState fragment) {
        synchronized (failedControlFragments) {
            if (failedControlFragments.size() == MAX_FAILED_CONTROL_FRAGMENTS) {
                RunState discarded = failedControlFragments.removeFirst();
                LOG.warnf("Replay control fragment retry capacity reached; discarding unwritten fragment %s.",
                    discarded.outputFile());
            }
            failedControlFragments.add(fragment);
        }
    }

    private void flushControlFragments() {
        for (String controlKey : controlRunStates.keySet()) {
            controlRunStates.computeIfPresent(controlKey, (ignored, runState) -> {
                if (!runState.events().isEmpty() && runState.persistedEventCount() < runState.events().size()) {
                    writeDocument(runState);
                }
                return runState;
            });
        }
        synchronized (failedControlFragments) {
            if (!failedControlFragments.isEmpty() && writeDocument(failedControlFragments.getFirst())) {
                failedControlFragments.removeFirst();
            }
        }
    }

    private void finalizeRun(
        String runId,
        String pipeline,
        Instant startedAt,
        long durationMs,
        PipelineReplayTopology topology,
        String status,
        String failureType,
        String failureMessage
    ) {
        if (runId == null || runId.isBlank()) {
            return;
        }
        RunState runState = runStates.computeIfAbsent(
            runId,
            ignored -> new RunState(resolveOutputFileForRun(pipeline, startedAt), pipeline, startedAt, topology, null));
        runState.pipeline(pipeline);
        runState.startedAt(startedAt);
        runState.topology(topology);
        runState.durationMs(durationMs);
        runState.status(status);
        runState.failureType(failureType);
        runState.failureMessage(failureMessage);
        writeDocument(runState);
        runStates.remove(runId, runState);
    }

    private boolean writeDocument(RunState runState) {
        if (runState == null
            || runState.outputFile() == null
            || runState.pipeline() == null
            || runState.startedAt() == null
            || runState.topology() == null) {
            return false;
        }
        try {
            Path outputFile = runState.outputFile();
            Path parent = outputFile.toAbsolutePath().normalize().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            List<PipelineExecutionEvent> eventsSnapshot = snapshotEvents(runState);
            PipelineReplayDocument document = new PipelineReplayDocument(
                runState.pipeline(),
                runState.startedAt(),
                runState.durationMs(),
                runState.status() == null ? "completed" : runState.status(),
                runState.failureType(),
                runState.failureMessage(),
                runState.runParameters(),
                PipelineReplayTopologyAugmenter.augment(runState.topology(), eventsSnapshot),
                eventsSnapshot);
            String json = PipelineJson.rebuild()
                .changeDefaultPropertyInclusion(v -> v.withValueInclusion(JsonInclude.Include.NON_NULL))
                .build()
                .writerWithDefaultPrettyPrinter()
                .writeValueAsString(document);
            Files.writeString(outputFile, json + System.lineSeparator(), StandardCharsets.UTF_8);
            runState.persistedEventCount(eventsSnapshot.size());
            LOG.infof("Wrote replay JSON with %d events to %s.", eventsSnapshot.size(), outputFile);
            return true;
        } catch (IOException e) {
            LOG.warnf(e, "Failed to write replay JSON to %s.", runState.outputFile());
            return false;
        }
    }

    private static List<PipelineExecutionEvent> snapshotEvents(RunState runState) {
        synchronized (runState.events()) {
            return List.copyOf(runState.events());
        }
    }

    private static Path resolveConfiguredOutputFile() {
        String configured = ConfigProvider.getConfig().getOptionalValue(REPLAY_FILE_PATH_KEY, String.class).orElse("").trim();
        if (configured.isBlank()) {
            return null;
        }
        return Path.of(configured);
    }

    private Path resolveOutputFileForRun(String pipeline, Instant startedAt) {
        if (configuredOutputFile == null) {
            return null;
        }
        if (!isDirectoryMode(configuredOutputFile)) {
            return configuredOutputFile;
        }
        String sanitizedPipeline = sanitizeFileToken(pipeline == null ? "pipeline" : pipeline);
        String startedAtToken = startedAt == null ? "unknown" : String.valueOf(startedAt.toEpochMilli());
        return configuredOutputFile.resolve(sanitizedPipeline + "-" + startedAtToken + "-" + UUID.randomUUID() + ".json");
    }

    private Path resolveControlOutputFile(String pipeline, Instant startedAt, long firstSequence) {
        String sanitizedPipeline = sanitizeFileToken(pipeline == null ? "pipeline" : pipeline);
        String startedAtToken = startedAt == null ? "unknown" : String.valueOf(startedAt.toEpochMilli());
        return configuredOutputFile.resolve(sanitizedPipeline + "-await-control-"
            + String.format(Locale.ROOT, "%020d", firstSequence) + "-" + startedAtToken + "-"
            + UUID.randomUUID() + ".json");
    }

    private static PipelineExecutionEvent relativeControlEvent(
        RunState runState,
        PipelineExecutionEvent event,
        Instant occurredAt,
        long sequence) {
        double timeSeconds = Duration.between(runState.startedAt(), occurredAt).toNanos() / 1_000_000_000d;
        return new PipelineExecutionEvent(
            event.traceId(),
            event.spanId(),
            event.parentSpanId(),
            event.itemId(),
            event.pipeline(),
            event.step(),
            event.service(),
            event.event(),
            timeSeconds,
            timeSeconds,
            0L,
            event.from(),
            event.to(),
            event.cardinality(),
            event.parentItemIds(),
            sequence,
            event.attempt(),
            event.errorType(),
            event.errorMessage(),
            event.attributes());
    }

    private static boolean isDirectoryMode(Path path) {
        Path absolute = path.toAbsolutePath().normalize();
        if (Files.exists(absolute)) {
            return Files.isDirectory(absolute);
        }
        String fileName = absolute.getFileName() == null ? "" : absolute.getFileName().toString().toLowerCase(Locale.ROOT);
        return !fileName.endsWith(".json");
    }

    private static String sanitizeFileToken(String raw) {
        return raw.replaceAll("[^A-Za-z0-9._-]+", "-");
    }

    private static final class RunState {
        private final Path outputFile;
        private final List<PipelineExecutionEvent> events = java.util.Collections.synchronizedList(new ArrayList<>());
        private volatile String pipeline;
        private volatile Instant startedAt;
        private volatile PipelineReplayTopology topology;
        private volatile PipelineReplayRunParameters runParameters;
        private volatile Long durationMs;
        private volatile String status = "running";
        private volatile String failureType;
        private volatile String failureMessage;
        private volatile int persistedEventCount;

        private RunState(
            Path outputFile,
            String pipeline,
            Instant startedAt,
            PipelineReplayTopology topology,
            PipelineReplayRunParameters runParameters
        ) {
            this.outputFile = outputFile;
            this.pipeline = pipeline;
            this.startedAt = startedAt;
            this.topology = topology;
            this.runParameters = runParameters;
        }

        Path outputFile() { return outputFile; }
        List<PipelineExecutionEvent> events() { return events; }
        void addEvent(PipelineExecutionEvent event) { events.add(event); }
        String pipeline() { return pipeline; }
        void pipeline(String pipeline) { this.pipeline = pipeline; }
        Instant startedAt() { return startedAt; }
        void startedAt(Instant startedAt) { this.startedAt = startedAt; }
        PipelineReplayTopology topology() { return topology; }
        void topology(PipelineReplayTopology topology) { this.topology = topology; }
        PipelineReplayRunParameters runParameters() { return runParameters; }
        Long durationMs() { return durationMs; }
        void durationMs(Long durationMs) { this.durationMs = durationMs; }
        String status() { return status; }
        void status(String status) { this.status = status; }
        String failureType() { return failureType; }
        void failureType(String failureType) { this.failureType = failureType; }
        String failureMessage() { return failureMessage; }
        void failureMessage(String failureMessage) { this.failureMessage = failureMessage; }
        int persistedEventCount() { return persistedEventCount; }
        void persistedEventCount(int persistedEventCount) { this.persistedEventCount = persistedEventCount; }
    }
}
