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

package org.pipelineframework;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.nio.file.Files;
import java.nio.file.Path;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.AssertSubscriber;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.branching.StepBranchingDescriptor;
import org.pipelineframework.branching.BranchVariantIdentity;
import org.pipelineframework.config.ParallelismPolicy;
import org.pipelineframework.config.PipelineStepConfig;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.config.StepConfig;
import org.pipelineframework.context.PipelineContext;
import org.pipelineframework.step.Configurable;
import org.pipelineframework.step.StepManyToMany;
import org.pipelineframework.step.StepManyToOne;
import org.pipelineframework.step.StepOneToMany;
import org.pipelineframework.step.StepOneToOne;
import org.pipelineframework.cache.CacheKeyStrategy;
import org.pipelineframework.cache.PipelineCacheReader;
import org.pipelineframework.telemetry.AwaitReplayLifecycleEvent;
import org.pipelineframework.telemetry.FilePipelineReplayExporter;
import org.pipelineframework.telemetry.PipelineExecutionEvent;
import org.pipelineframework.telemetry.PipelineReplayDocument;
import org.pipelineframework.telemetry.PipelineReplayExporter;
import org.pipelineframework.telemetry.PipelineReplayRunParameters;
import org.pipelineframework.telemetry.PipelineReplayTopology;
import org.pipelineframework.telemetry.PipelineTelemetry;
import org.pipelineframework.telemetry.PipelineRunContext;
import org.pipelineframework.telemetry.RetryAmplificationGuardMode;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PipelineReplayExecutionTest {

    @TempDir
    Path tempDir;

    private InMemorySpanExporter spanExporter;
    private SdkTracerProvider tracerProvider;
    private InMemoryMetricReader metricReader;
    private SdkMeterProvider meterProvider;
    private final List<FilePipelineReplayExporter> fileExporters = new ArrayList<>();

    @BeforeEach
    void setUp() {
        spanExporter = InMemorySpanExporter.create();
        tracerProvider = SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build();
        metricReader = InMemoryMetricReader.create();
        meterProvider = SdkMeterProvider.builder()
            .registerMetricReader(metricReader)
            .build();
        OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
            .setTracerProvider(tracerProvider)
            .setMeterProvider(meterProvider)
            .build();
        GlobalOpenTelemetry.resetForTest();
        GlobalOpenTelemetry.set(sdk);
    }

    @AfterEach
    void tearDown() {
        fileExporters.forEach(FilePipelineReplayExporter::close);
        tracerProvider.shutdown();
        meterProvider.shutdown();
        GlobalOpenTelemetry.resetForTest();
    }

    private FilePipelineReplayExporter fileExporter(Path output) {
        FilePipelineReplayExporter exporter = new FilePipelineReplayExporter(output);
        fileExporters.add(exporter);
        return exporter;
    }

    @Test
    void emitsReplayEventsForOneToOneOneToManyAndManyToOne() {
        CollectingExporter exporter = new CollectingExporter();
        PipelineTelemetry telemetry = new PipelineTelemetry(new ReplayEnabledPipelineStepConfig(), exporter, topology());

        Payload inputPayload = new Payload("alpha");
        Multi<Payload> input = Multi.createFrom().item(inputPayload);
        PipelineRunContext runContext = telemetry.startRun(input, 3, ParallelismPolicy.AUTO, 4);

        Object current = input;
        current = PipelineStepExecutor.applyOneToOneUnchecked(new PrefixStep(), current, false, 4, telemetry, runContext, null, null);
        current = PipelineStepExecutor.applyOneToManyUnchecked(new SplitStep(), current, false, 4, telemetry, runContext, null);
        current = PipelineStepExecutor.applyManyToOneUnchecked(new MergeStep(), current, telemetry, runContext, null);
        Uni<Payload> completed = (Uni<Payload>) telemetry.instrumentRunCompletion(current, runContext);

        Payload output = completed.await().indefinitely();

        assertEquals("pref-alpha|pref-alpha-a+pref-alpha|pref-alpha-b", output.value());
        assertTrue(exporter.events.stream().anyMatch(event -> "start".equals(event.event())));
        assertTrue(exporter.events.stream().anyMatch(event -> "emit".equals(event.event())));
        assertTrue(exporter.events.stream().anyMatch(event -> "success".equals(event.event())));
        assertNotNull(exporter.runParameters);
        assertEquals("auto", findParameterValue(exporter.runParameters, "pipeline.parallelism"));
        assertEquals("4", findParameterValue(exporter.runParameters, "pipeline.max-concurrency"));
        assertEquals("prefer-cache", findParameterValue(exporter.runParameters, "pipeline.cache.policy"));
        assertEquals("file", findParameterValue(exporter.runParameters, "pipeline.telemetry.replay.exporter"));
        assertEquals("log", findParameterValue(exporter.runParameters, "pipeline.item-reject.provider"));

        List<PipelineExecutionEvent> fanOut = exporter.events.stream()
            .filter(event -> "emit".equals(event.event()) && "Split".equals(event.step()))
            .toList();
        assertEquals(2, fanOut.size());
        assertTrue(fanOut.stream().allMatch(event -> event.parentItemIds() != null && event.parentItemIds().size() == 1));

        PipelineExecutionEvent mergeEmit = exporter.events.stream()
            .filter(event -> "emit".equals(event.event()) && "Merge".equals(event.step()))
            .findFirst()
            .orElseThrow();
        assertNotNull(mergeEmit.parentItemIds());
        assertEquals(2, mergeEmit.parentItemIds().size());
        assertTrue(mergeEmit.parentItemIds().contains(fanOut.get(0).itemId()));
        assertTrue(mergeEmit.parentItemIds().contains(fanOut.get(1).itemId()));
    }

    @Test
    void emitsReplayEventsForManyToMany() {
        CollectingExporter exporter = new CollectingExporter();
        PipelineTelemetry telemetry = new PipelineTelemetry(new ReplayEnabledPipelineStepConfig(), exporter, manyToManyTopology());

        Multi<Payload> input = Multi.createFrom().items(new Payload("alpha"), new Payload("beta"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);

        Object current = PipelineStepExecutor.applyManyToManyUnchecked(
            new TransformStep(), input, telemetry, runContext, null);
        List<Payload> output = ((Multi<Payload>) telemetry.instrumentRunCompletion(current, runContext))
            .collect().asList().await().indefinitely();

        assertEquals(List.of(new Payload("transformed-alpha"), new Payload("transformed-beta")), output);
        assertEquals(1, exporter.events.stream()
            .filter(event -> "start".equals(event.event()) && "Transform".equals(event.step())).count());
        assertEquals(1, exporter.events.stream()
            .filter(event -> "success".equals(event.event()) && "Transform".equals(event.step())).count());
        List<PipelineExecutionEvent> emitted = exporter.events.stream()
            .filter(event -> "emit".equals(event.event()) && "Transform".equals(event.step()))
            .toList();
        assertEquals(2, emitted.size());
    }

    @Test
    void emitsRetryEventWithAttemptCount() {
        CollectingExporter exporter = new CollectingExporter();
        PipelineTelemetry telemetry = new PipelineTelemetry(new ReplayEnabledPipelineStepConfig(), exporter, retryTopology());

        Uni<Payload> input = Uni.createFrom().item(new Payload("beta"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);
        Object current = PipelineStepExecutor.applyOneToOneUnchecked(
            new RetryOnceStep(), input, false, 4, telemetry, runContext, null, null);
        Uni<Payload> completed = (Uni<Payload>) telemetry.instrumentRunCompletion(current, runContext);

        Payload output = completed.await().indefinitely();

        assertEquals("retry-beta", output.value());
        PipelineExecutionEvent retry = exporter.events.stream()
            .filter(event -> "retry".equals(event.event()))
            .findFirst()
            .orElseThrow();
        assertEquals(1, retry.attempt());
        assertEquals(IllegalStateException.class.getName(), retry.errorType());
    }

    @Test
    void flushesReplayStateOnTerminalFailure() {
        CollectingExporter exporter = new CollectingExporter();
        PipelineTelemetry telemetry = new PipelineTelemetry(new ReplayEnabledPipelineStepConfig(), exporter, failureTopology());

        Uni<Payload> input = Uni.createFrom().item(new Payload("gamma"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);
        Object current = PipelineStepExecutor.applyOneToOneUnchecked(
            new AlwaysFailStep(), input, false, 4, telemetry, runContext, null, null);
        Uni<Payload> completed = (Uni<Payload>) telemetry.instrumentRunCompletion(current, runContext);

        IllegalArgumentException failure =
            assertThrows(IllegalArgumentException.class, () -> completed.await().indefinitely());

        assertNotNull(failure);
        assertEquals("failed", exporter.status);
        assertEquals(IllegalArgumentException.class.getName(), exporter.failureType);
        assertEquals("boom", exporter.failureMessage);
        assertTrue(exporter.durationMs >= 0L);
        assertTrue(exporter.events.stream().anyMatch(event -> "start".equals(event.event())));
        assertTrue(exporter.events.stream().anyMatch(event -> "error".equals(event.event())));
    }

    @Test
    void flushesReplayStateWhenRunIsAbortedExternally() {
        CollectingExporter exporter = new CollectingExporter();
        PipelineTelemetry telemetry = new PipelineTelemetry(new ReplayEnabledPipelineStepConfig(), exporter, failureTopology());

        Uni<Payload> input = Uni.createFrom().item(new Payload("delta"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);
        Object current = PipelineStepExecutor.applyOneToOneUnchecked(
            new NeverCompletesStep(), input, false, 4, telemetry, runContext, null, null);
        telemetry.instrumentRunCompletion(current, runContext);

        telemetry.abortActiveRun(new PipelineKillSwitchException("kill", "retry_amplification", "global"));
        telemetry.abortActiveRun(new PipelineKillSwitchException("kill", "retry_amplification", "global"));

        assertEquals("failed", exporter.status);
        assertEquals(PipelineKillSwitchException.class.getName(), exporter.failureType);
        assertEquals("kill", exporter.failureMessage);
        assertTrue(exporter.durationMs >= 0L);
    }

    @Test
    void emitsOneReplayCancellationForAnInstrumentedUni() {
        CollectingExporter exporter = new CollectingExporter();
        PipelineTelemetry telemetry = new PipelineTelemetry(
            new ReplayEnabledPipelineStepConfig(), exporter, cancellationTopology());
        Uni<Payload> input = Uni.createFrom().item(new Payload("cancel-uni"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);

        Uni<Payload> current = (Uni<Payload>) PipelineStepExecutor.applyOneToOneUnchecked(
            new NeverCompletesStep(), input, false, 4, telemetry, runContext, null, null);
        try {
            var subscription = current.subscribe().with(ignored -> { });
            subscription.cancel();
        } finally {
            telemetry.abortRun(runContext, new java.util.concurrent.CancellationException("test cancellation"));
        }

        assertReplayCancelledOnly(exporter, "NeverCompletes");
    }

    @Test
    void emitsOneReplayCancellationForAnInstrumentedMulti() {
        CollectingExporter exporter = new CollectingExporter();
        PipelineTelemetry telemetry = new PipelineTelemetry(
            new ReplayEnabledPipelineStepConfig(), exporter, cancellationTopology());
        Multi<Payload> input = Multi.createFrom().item(new Payload("cancel-multi"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);

        Multi<Payload> current = (Multi<Payload>) PipelineStepExecutor.applyManyToManyUnchecked(
            new NeverCompletesTransformStep(), input, telemetry, runContext, null);
        try {
            AssertSubscriber<Payload> subscriber = current.subscribe().withSubscriber(AssertSubscriber.create(1));
            subscriber.cancel();
        } finally {
            telemetry.abortRun(runContext, new java.util.concurrent.CancellationException("test cancellation"));
        }

        assertReplayCancelledOnly(exporter, "NeverCompletesTransform");
    }

    private void assertReplayCancelledOnly(CollectingExporter exporter, String step) {
        List<PipelineExecutionEvent> terminalEvents = exporter.events.stream()
            .filter(event -> step.equals(event.step()))
            .filter(event -> List.of("cancelled", "success", "error").contains(event.event()))
            .toList();
        assertEquals(1, terminalEvents.size());
        assertEquals("cancelled", terminalEvents.getFirst().event());
        List<SpanData> stepSpans = spanExporter.getFinishedSpanItems().stream()
            .filter(span -> "tpf.step".equals(span.getName()))
            .toList();
        assertEquals(1, stepSpans.size());
        assertEquals(1, stepSpans.getFirst().getEvents().stream()
            .filter(event -> "tpf.step.cancelled".equals(event.getName()))
            .count());
    }

    @Test
    void fileReplayExporterWritesReplayJsonOnSuccess() throws Exception {
        Path output = tempDir.resolve("success-replay.json");
        PipelineTelemetry telemetry = new PipelineTelemetry(
            new ReplayEnabledPipelineStepConfig(output.toString()),
            fileExporter(output),
            topology());

        Payload inputPayload = new Payload("alpha");
        Multi<Payload> input = Multi.createFrom().item(inputPayload);
        PipelineRunContext runContext = telemetry.startRun(input, 3, ParallelismPolicy.AUTO, 4);

        Object current = input;
        current = PipelineStepExecutor.applyOneToOneUnchecked(new PrefixStep(), current, false, 4, telemetry, runContext, null, null);
        current = PipelineStepExecutor.applyOneToManyUnchecked(new SplitStep(), current, false, 4, telemetry, runContext, null);
        current = PipelineStepExecutor.applyManyToOneUnchecked(new MergeStep(), current, telemetry, runContext, null);
        ((Uni<Payload>) telemetry.instrumentRunCompletion(current, runContext)).await().indefinitely();

        assertTrue(Files.isRegularFile(output));
        PipelineReplayDocument document = PipelineJson.mapper().readValue(output.toFile(), PipelineReplayDocument.class);
        assertEquals("completed", document.status());
        assertNotNull(document.runParameters());
        assertFalse(document.runParameters().sections().isEmpty());
        assertTrue(document.events().stream().anyMatch(event -> "success".equals(event.event())));
    }

    @Test
    void fileReplayExporterWritesReplayJsonOnAbort() throws Exception {
        Path output = tempDir.resolve("failed-replay.json");
        PipelineTelemetry telemetry = new PipelineTelemetry(
            new ReplayEnabledPipelineStepConfig(output.toString()),
            fileExporter(output),
            failureTopology());

        Uni<Payload> input = Uni.createFrom().item(new Payload("delta"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);
        Object current = PipelineStepExecutor.applyOneToOneUnchecked(
            new NeverCompletesStep(), input, false, 4, telemetry, runContext, null, null);
        telemetry.instrumentRunCompletion(current, runContext);

        telemetry.abortActiveRun(new PipelineKillSwitchException("kill", "retry_amplification", "global"));

        assertTrue(Files.isRegularFile(output));
        PipelineReplayDocument document = PipelineJson.mapper().readValue(output.toFile(), PipelineReplayDocument.class);
        assertEquals("failed", document.status());
        assertEquals(PipelineKillSwitchException.class.getName(), document.failureType());
        assertEquals("kill", document.failureMessage());
        assertNotNull(document.runParameters());
        assertFalse(document.runParameters().sections().isEmpty());
    }

    @Test
    void fileReplayExporterWritesOneReplayFilePerRunWhenConfiguredPathIsDirectory() throws Exception {
        Path outputDir = tempDir.resolve("replay-runs");
        PipelineTelemetry telemetry = new PipelineTelemetry(
            new ReplayEnabledPipelineStepConfig(outputDir.toString()),
            fileExporter(outputDir),
            topology());

        for (String value : List.of("alpha", "beta")) {
            Multi<Payload> input = Multi.createFrom().item(new Payload(value));
            PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);
            Object current = PipelineStepExecutor.applyOneToOneUnchecked(
                new PrefixStep(), input, false, 4, telemetry, runContext, null, null);
            ((Multi<Payload>) telemetry.instrumentRunCompletion(current, runContext)).collect().asList().await().indefinitely();
        }

        List<Path> replayFiles;
        try (var replayFileStream = Files.list(outputDir)) {
            replayFiles = replayFileStream
                .filter(path -> path.getFileName().toString().endsWith(".json"))
                .sorted()
                .toList();
        }
        assertEquals(2, replayFiles.size());
        for (Path replayFile : replayFiles) {
            PipelineReplayDocument document = PipelineJson.mapper().readValue(replayFile.toFile(), PipelineReplayDocument.class);
            assertEquals("completed", document.status());
            assertTrue(document.events().stream().anyMatch(event -> "success".equals(event.event())));
        }
    }

    @Test
    void fileReplayExporterWritesAwaitLifecycleControlFragmentInDirectoryMode() throws Exception {
        Path outputDir = tempDir.resolve("await-control-runs");
        PipelineTelemetry telemetry = new PipelineTelemetry(
            new ReplayEnabledPipelineStepConfig(outputDir.toString()),
            fileExporter(outputDir),
            awaitTopology());

        telemetry.recordAwaitLifecycle(new AwaitReplayLifecycleEvent(
            AwaitReplayLifecycleEvent.UNIT_ITEM_COMPLETED,
            "exec-1",
            "unit-1",
            "AwaitProvider",
            1,
            "WAITING_EXTERNAL",
            "interaction-1",
            "correlation-1",
            "kafka",
            0,
            2,
            1,
            true));

        List<Path> replayFiles;
        try (var replayFileStream = Files.list(outputDir)) {
            replayFiles = replayFileStream
                .filter(path -> path.getFileName().toString().endsWith(".json"))
                .sorted()
                .toList();
        }
        assertEquals(1, replayFiles.size());
        PipelineReplayDocument document = PipelineJson.mapper().readValue(replayFiles.getFirst().toFile(), PipelineReplayDocument.class);
        assertEquals("completed", document.status());
        PipelineExecutionEvent event = document.events().getFirst();
        assertEquals(AwaitReplayLifecycleEvent.UNIT_ITEM_COMPLETED, event.event());
        assertEquals("AwaitProvider", event.step());
        assertEquals("unit-1", event.attributes().get("tpf.await.unit_id"));
        assertEquals("interaction-1", event.attributes().get("tpf.await.interaction_id"));
        assertEquals("2", event.attributes().get("tpf.await.expected_item_count"));
        assertEquals("1", event.attributes().get("tpf.await.completed_item_count"));

        Path firstFragment = replayFiles.getFirst();
        Files.delete(firstFragment);
        Files.createDirectory(firstFragment);
        for (int index = 1; index < 513; index++) {
            telemetry.recordAwaitLifecycle(new AwaitReplayLifecycleEvent(
                AwaitReplayLifecycleEvent.UNIT_ITEM_COMPLETED,
                "exec-1",
                "unit-1",
                "AwaitProvider",
                1,
                "WAITING_EXTERNAL",
                "interaction-" + index,
                "correlation-1",
                "kafka",
                0,
                2,
                1,
                true));
        }
        Files.delete(firstFragment);
        awaitControlEventCount(outputDir, 513);
        telemetry.recordAwaitLifecycle(new AwaitReplayLifecycleEvent(
            AwaitReplayLifecycleEvent.UNIT_ITEM_COMPLETED,
            "exec-1",
            "unit-1",
            "AwaitProvider",
            1,
            "WAITING_EXTERNAL",
            "interaction-513",
            "correlation-1",
            "kafka",
            0,
            2,
            1,
            true));
        awaitControlEventCount(outputDir, 514);
        for (int index = 514; index < 1024; index++) {
            telemetry.recordAwaitLifecycle(new AwaitReplayLifecycleEvent(
                AwaitReplayLifecycleEvent.UNIT_ITEM_COMPLETED,
                "exec-1",
                "unit-1",
                "AwaitProvider",
                1,
                "WAITING_EXTERNAL",
                "interaction-" + index,
                "correlation-1",
                "kafka",
                0,
                2,
                1,
                true));
        }
        try (var replayFileStream = Files.list(outputDir)) {
            replayFiles = replayFileStream.filter(path -> path.toString().endsWith(".json")).sorted().toList();
        }
        assertEquals(2, replayFiles.size(), "Control events should roll into bounded replay fragments.");
        int totalEvents = 0;
        long expectedSequence = 1;
        for (Path replayFile : replayFiles) {
            PipelineReplayDocument fragment = PipelineJson.mapper().readValue(replayFile.toFile(), PipelineReplayDocument.class);
            assertEquals(512, fragment.events().size());
            for (PipelineExecutionEvent fragmentEvent : fragment.events()) {
                assertEquals(Long.valueOf(expectedSequence++), fragmentEvent.sequence());
            }
            totalEvents += fragment.events().size();
        }
        assertEquals(1024, totalEvents);
    }

    private static void awaitControlEventCount(Path outputDir, int expected) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            try (var replayFileStream = Files.list(outputDir)) {
                int persisted = 0;
                for (Path replayFile : replayFileStream.filter(Files::isRegularFile).toList()) {
                    PipelineReplayDocument fragment = PipelineJson.mapper()
                        .readValue(replayFile.toFile(), PipelineReplayDocument.class);
                    persisted += fragment.events().size();
                }
                if (persisted == expected) {
                    return;
                }
            } catch (java.io.IOException | tools.jackson.core.JacksonException ignored) {
                // A scheduled flush can replace a fragment while the test reads it.
            }
            Thread.sleep(25);
        }
        throw new AssertionError("Timed out waiting for " + expected + " persisted control events.");
    }

    @Test
    void controlFragmentsKeepOrderWhenEventsShareTimestamp() throws Exception {
        Path outputDir = tempDir.resolve("same-time-control");
        FilePipelineReplayExporter exporter = fileExporter(outputDir);
        Instant occurredAt = Instant.parse("2026-10-01T12:00:00Z");
        PipelineExecutionEvent event = new PipelineExecutionEvent(
            "trace", "span", "parent", "item", "payments", "Await", "provider",
            "unit_item_completed", 0d, 0d, 0L, "source", "await", "ONE_TO_MANY",
            List.of(), 0L, 0, "", "", Map.of());
        for (int index = 0; index < 513; index++) {
            exporter.emitControlEvent("payments", occurredAt, awaitTopology(), event);
        }
        List<Path> files;
        try (var paths = Files.list(outputDir)) {
            files = paths.sorted().toList();
        }
        assertEquals(2, files.size());
        PipelineReplayDocument first = PipelineJson.mapper().readValue(files.getFirst().toFile(), PipelineReplayDocument.class);
        PipelineReplayDocument second = PipelineJson.mapper().readValue(files.getLast().toFile(), PipelineReplayDocument.class);
        assertEquals(512, first.events().size());
        assertEquals(1, second.events().size());
        assertEquals(Long.valueOf(1L), first.events().getFirst().sequence());
        assertEquals(Long.valueOf(513L), second.events().getFirst().sequence());
    }

    @Test
    void replayStaysColdWhenReplayExportIsDisabled() {
        Path output = tempDir.resolve("disabled-replay.json");
        PipelineTelemetry telemetry = new PipelineTelemetry(
            new ReplayDisabledPipelineStepConfig(output.toString()),
            fileExporter(output),
            topology());

        Uni<Payload> input = Uni.createFrom().item(new Payload("zeta"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);
        Object current = PipelineStepExecutor.applyOneToOneUnchecked(
            new PrefixStep(), input, false, 4, telemetry, runContext, null, null);
        ((Uni<Payload>) telemetry.instrumentRunCompletion(current, runContext)).await().indefinitely();

        assertFalse(Files.exists(output));
        assertNotNull(runContext);
        assertEquals(null, runContext.replayState());
    }

    @Test
    void replayStaysColdWhenPrerequisitesAreMissing() {
        Path output = tempDir.resolve("misconfigured-replay.json");
        PipelineTelemetry telemetry = new PipelineTelemetry(
            new ReplayMissingPrerequisitesPipelineStepConfig(output.toString()),
            fileExporter(output),
            topology());

        Uni<Payload> input = Uni.createFrom().item(new Payload("eta"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);
        Object current = PipelineStepExecutor.applyOneToOneUnchecked(
            new PrefixStep(), input, false, 4, telemetry, runContext, null, null);
        ((Uni<Payload>) telemetry.instrumentRunCompletion(current, runContext)).await().indefinitely();

        assertFalse(Files.exists(output));
        assertEquals(null, runContext.replayState());
    }

    @Test
    void emitsCacheHitReplayEventAndPreservesOrdinaryStepEvents() {
        CollectingExporter exporter = new CollectingExporter();
        PipelineTelemetry telemetry = new PipelineTelemetry(new ReplayEnabledPipelineStepConfig(), exporter, cacheHitTopology());
        PipelineRunner.CacheReadSupport support = new PipelineRunner.CacheReadSupport(
            new PipelineCacheReader() {
                @Override
                public Uni<Optional<Object>> get(String key) {
                    return Uni.createFrom().item(Optional.of(new Payload("cached-alpha")));
                }

                @Override
                public Uni<Boolean> exists(String key) {
                    return Uni.createFrom().item(true);
                }
            },
            List.<CacheKeyStrategy>of((item, context) -> Optional.of("key")),
            "prefer-cache");
        PipelineContext context = new PipelineContext("v1", null, "prefer-cache");

        Uni<Payload> input = Uni.createFrom().item(new Payload("alpha"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);
        Object current = PipelineStepExecutor.applyOneToOneUnchecked(
            new PrefixStep(), input, false, 4, telemetry, runContext, support, context);
        Payload output = ((Uni<Payload>) telemetry.instrumentRunCompletion(current, runContext)).await().indefinitely();

        assertEquals("cached-alpha", output.value());
        assertTrue(exporter.events.stream().anyMatch(event -> "cache_hit".equals(event.event())));
        assertTrue(exporter.events.stream().anyMatch(event -> "start".equals(event.event())));
        assertTrue(exporter.events.stream().anyMatch(event -> "success".equals(event.event())));
    }

    @Test
    void emitsRejectReplayEventAndAugmentsTopologyWithRejectNode() throws Exception {
        Path output = tempDir.resolve("reject-replay.json");
        PipelineTelemetry telemetry = new PipelineTelemetry(
            new ReplayEnabledPipelineStepConfig(output.toString()),
            fileExporter(output),
            rejectTopology());

        Uni<Payload> input = Uni.createFrom().item(new Payload("reject-me"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);
        Object current = PipelineStepExecutor.applyOneToOneUnchecked(
            new RejectingStep(), input, false, 4, telemetry, runContext, null, null);
        ((Uni<Payload>) telemetry.instrumentRunCompletion(current, runContext)).await().indefinitely();

        PipelineReplayDocument document = PipelineJson.mapper().readValue(output.toFile(), PipelineReplayDocument.class);
        assertTrue(document.events().stream().anyMatch(event -> "reject".equals(event.event())));
        assertTrue(document.topology().steps().stream()
            .anyMatch(step -> "reject".equals(step.pluginKind()) && step.step().equals("Rejects Rejecting")));
    }

    @Test
    void emitsSkipReplayEventForNonApplicableBranchStep() {
        CollectingExporter exporter = new CollectingExporter();
        PipelineTelemetry telemetry = new PipelineTelemetry(new ReplayEnabledPipelineStepConfig(), exporter, branchSkipTopology());

        Uni<DigitalPayload> input = Uni.createFrom().item(new DigitalPayload("digital-1"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);
        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            0,
            "PhysicalOnly",
            PhysicalOnlyStep.class.getName(),
            PhysicalPayload.class.getName(),
            PhysicalPayload.class,
            List.of("PhysicalPayload"),
            List.of(PhysicalPayload.class.getName()),
            List.of(PhysicalPayload.class),
            false);

        Object current = PipelineStepExecutor.applyOneToOneUnchecked(
            new PhysicalOnlyStep(),
            input,
            false,
            4,
            telemetry,
            runContext,
            null,
            null,
            null,
            descriptor);
        Object output = ((Uni<?>) telemetry.instrumentRunCompletion(current, runContext)).await().indefinitely();

        assertEquals(new DigitalPayload("digital-1"), output);
        PipelineExecutionEvent skip = exporter.events.stream()
            .filter(event -> "skip".equals(event.event()))
            .findFirst()
            .orElseThrow();
        assertEquals("PhysicalOnly", skip.step());
        assertEquals("not_applicable", skip.attributes().get("reason"));
        assertEquals("PhysicalPayload", skip.attributes().get("acceptedTypes"));
        assertTrue(exporter.events.stream().noneMatch(event ->
            "start".equals(event.event()) && "PhysicalOnly".equals(event.step())));
        assertTrue(exporter.events.stream().noneMatch(event ->
            "success".equals(event.event()) && "PhysicalOnly".equals(event.step())));
    }

    @Test
    void recordsDeclaredOneofIdentityOnBranchSkipReplayEvents() {
        CollectingExporter exporter = new CollectingExporter();
        PipelineTelemetry telemetry = new PipelineTelemetry(new ReplayEnabledPipelineStepConfig(), exporter, branchSkipTopology());
        Uni<PaymentStatusEnvelope> input = Uni.createFrom().item(PaymentStatusEnvelope.digital("digital-1"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);
        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            0,
            "PhysicalOnly",
            PhysicalOnlyStep.class.getName(),
            PhysicalPayload.class.getName(),
            PhysicalPayload.class,
            List.of("PhysicalPayload"),
            List.of(PhysicalPayload.class.getName()),
            List.of(PhysicalPayload.class),
            List.of(new BranchVariantIdentity("PaymentStatus", "digital", "DigitalPayload")),
            List.of(),
            List.of(),
            false);

        Object current = PipelineStepExecutor.applyOneToOneUnchecked(
            new PhysicalOnlyStep(), input, false, 4, telemetry, runContext, null, null, null, descriptor);
        ((Uni<?>) telemetry.instrumentRunCompletion(current, runContext)).await().indefinitely();

        PipelineExecutionEvent skip = exporter.events.stream()
            .filter(event -> "skip".equals(event.event()))
            .findFirst()
            .orElseThrow();
        assertEquals("PaymentStatus", skip.attributes().get("unionName"));
        assertEquals("digital", skip.attributes().get("discriminator"));
        assertEquals("DigitalPayload", skip.attributes().get("payloadContract"));
    }

    @Test
    void recordsDeclaredOneofIdentityForMultiBranchSkips() {
        CollectingExporter exporter = new CollectingExporter();
        PipelineTelemetry telemetry = new PipelineTelemetry(new ReplayEnabledPipelineStepConfig(), exporter, branchSkipTopology());
        Multi<PaymentStatusEnvelope> input = Multi.createFrom().items(
            PaymentStatusEnvelope.digital("digital-1"), PaymentStatusEnvelope.digital("digital-2"));
        PipelineRunContext runContext = telemetry.startRun(input, 1, ParallelismPolicy.AUTO, 4);
        StepBranchingDescriptor descriptor = new StepBranchingDescriptor(
            0, "PhysicalOnly", PhysicalOnlyStep.class.getName(), PhysicalPayload.class.getName(), PhysicalPayload.class,
            List.of("PhysicalPayload"), List.of(PhysicalPayload.class.getName()), List.of(PhysicalPayload.class),
            List.of(new BranchVariantIdentity("PaymentStatus", "digital", "DigitalPayload")), List.of(), List.of(), false);

        Object current = PipelineStepExecutor.applyOneToOneUnchecked(
            new PhysicalOnlyStep(), input, false, 4, telemetry, runContext, null, null, null, descriptor);
        ((Multi<?>) telemetry.instrumentRunCompletion(current, runContext)).collect().asList().await().indefinitely();

        List<PipelineExecutionEvent> skips = exporter.events.stream()
            .filter(event -> "skip".equals(event.event()))
            .toList();
        assertEquals(2, skips.size());
        assertTrue(skips.stream().allMatch(skip ->
            "PaymentStatus".equals(skip.attributes().get("unionName"))
                && "digital".equals(skip.attributes().get("discriminator"))
                && "DigitalPayload".equals(skip.attributes().get("payloadContract"))));
    }

    @Test
    void recordsDistinctStepsForSharedClassPolyglotTelemetryStepIdentity(@TempDir Path tempDir) throws Exception {
        String k1 = org.pipelineframework.telemetry.TelemetryStepIdentity.polyglotKey("ingest-product");
        String k2 = org.pipelineframework.telemetry.TelemetryStepIdentity.polyglotKey("generate-script");
        String k3 = org.pipelineframework.telemetry.TelemetryStepIdentity.polyglotKey("compose-video");
        PipelineReplayTopology polyglotTopology = new PipelineReplayTopology(
            "ProductVideo",
            List.of(
                new PipelineReplayTopology.Step(k1, "Ingest Product", "Ingest Product", "one-to-one", 0, false, null, null, "primary", null, false),
                new PipelineReplayTopology.Step(k2, "Generate Script", "Generate Script", "one-to-one", 1, false, null, null, "primary", null, false),
                new PipelineReplayTopology.Step(k3, "Compose Video", "Compose Video", "one-to-one", 2, false, null, null, "primary", null, false)
            ),
            List.of(
                new PipelineReplayTopology.Transition("Ingest Product->Generate Script", k1, k2, "Ingest Product", "Generate Script", "Ingest Product", "Generate Script", "one-to-one", "primary"),
                new PipelineReplayTopology.Transition("Generate Script->Compose Video", k2, k3, "Generate Script", "Compose Video", "Generate Script", "Compose Video", "one-to-one", "primary")
            ));

        Path replayFile = tempDir.resolve("polyglot-replay.json");
        FilePipelineReplayExporter exporter = fileExporter(replayFile);
        PipelineTelemetry telemetry = new PipelineTelemetry(new ReplayEnabledPipelineStepConfig(), exporter, polyglotTopology);

        Uni<Payload> input = Uni.createFrom().item(new Payload("job-1"));
        PipelineRunContext runContext = telemetry.startRun(input, 3, ParallelismPolicy.SEQUENTIAL, 1);

        Object current = input;
        current = PipelineStepExecutor.applyOneToOneUnchecked(new SharedClassNamedStep("ingest-product", ":ingested"), current, false, 1, telemetry, runContext, null, null);
        current = PipelineStepExecutor.applyOneToOneUnchecked(new SharedClassNamedStep("generate-script", ":scripted"), current, false, 1, telemetry, runContext, null, null);
        current = PipelineStepExecutor.applyOneToOneUnchecked(new SharedClassNamedStep("compose-video", ":rendered"), current, false, 1, telemetry, runContext, null, null);
        @SuppressWarnings("unchecked")
        Uni<Payload> completed = (Uni<Payload>) telemetry.instrumentRunCompletion(current, runContext);

        Payload output = completed.await().indefinitely();
        assertEquals("job-1:ingested:scripted:rendered", output.value());

        PipelineReplayDocument document = PipelineJson.mapper().readValue(Files.readString(replayFile), PipelineReplayDocument.class);
        assertEquals("ProductVideo", document.pipeline());
        assertEquals("completed", document.status());
        assertEquals(3, document.topology().steps().size());
        List<String> startedSteps = document.events().stream()
            .filter(event -> "start".equals(event.event()))
            .map(PipelineExecutionEvent::step)
            .toList();
        assertEquals(List.of("Ingest Product", "Generate Script", "Compose Video"), startedSteps);
        List<String> emitTargets = document.events().stream()
            .filter(event -> "emit".equals(event.event()))
            .map(event -> event.from() + "->" + event.to())
            .toList();
        assertEquals(
            List.of("Ingest Product->Generate Script", "Generate Script->Compose Video", "Compose Video->null"),
            emitTargets);
    }

    private static final class SharedClassNamedStep extends org.pipelineframework.step.ConfigurableStep
        implements StepOneToOne<Payload, Payload>, org.pipelineframework.telemetry.TelemetryStepIdentity {
        private final String stepId;
        private final String suffix;

        private SharedClassNamedStep(String stepId, String suffix) {
            this.stepId = stepId;
            this.suffix = suffix;
        }

        @Override
        public String telemetryStepKey() {
            return org.pipelineframework.telemetry.TelemetryStepIdentity.polyglotKey(stepId);
        }

        @Override
        public Uni<Payload> applyOneToOne(Payload input) {
            return Uni.createFrom().item(new Payload(input.value() + suffix));
        }
    }

    private PipelineReplayTopology topology() {
        String step1 = PrefixStep.class.getName();
        String step2 = SplitStep.class.getName();
        String step3 = MergeStep.class.getName();
        return new PipelineReplayTopology(
            "csv-payments",
            List.of(
                new PipelineReplayTopology.Step(step1, "Prefix", "PrefixService", "one-to-one", 0, false, null, null),
                new PipelineReplayTopology.Step(step2, "Split", "SplitService", "one-to-many", 1, false, null, null),
                new PipelineReplayTopology.Step(step3, "Merge", "MergeService", "many-to-one", 2, false, null, null)
            ),
            List.of(
                new PipelineReplayTopology.Transition("Prefix->Split", step1, step2, "Prefix", "Split",
                    "PrefixService", "SplitService", "one-to-one"),
                new PipelineReplayTopology.Transition("Split->Merge", step2, step3, "Split", "Merge",
                    "SplitService", "MergeService", "one-to-many")
            ));
    }

    private PipelineReplayTopology manyToManyTopology() {
        String step = TransformStep.class.getName();
        return new PipelineReplayTopology(
            "csv-payments",
            List.of(new PipelineReplayTopology.Step(step, "Transform", "TransformService", "many-to-many", 0, false, null, null)),
            List.of());
    }

    private PipelineReplayTopology retryTopology() {
        String step = RetryOnceStep.class.getName();
        return new PipelineReplayTopology(
            "csv-payments",
            List.of(new PipelineReplayTopology.Step(step, "RetryOnce", "RetryOnceService", "one-to-one", 0, false, null, null)),
            List.of());
    }

    private PipelineReplayTopology failureTopology() {
        String step = AlwaysFailStep.class.getName();
        return new PipelineReplayTopology(
            "csv-payments",
            List.of(new PipelineReplayTopology.Step(step, "AlwaysFail", "AlwaysFailService", "one-to-one", 0, false, null, null)),
            List.of());
    }

    private PipelineReplayTopology cancellationTopology() {
        String uniStep = NeverCompletesStep.class.getName();
        String multiStep = NeverCompletesTransformStep.class.getName();
        return new PipelineReplayTopology(
            "csv-payments",
            List.of(
                new PipelineReplayTopology.Step(uniStep, "NeverCompletes", "NeverCompletesService", "one-to-one", 0, false, null, null),
                new PipelineReplayTopology.Step(multiStep, "NeverCompletesTransform", "NeverCompletesTransformService", "many-to-many", 1, false, null, null)),
            List.of());
    }

    private PipelineReplayTopology cacheHitTopology() {
        String step = PrefixStep.class.getName();
        String cacheStep = "org.pipelineframework.synthetic.CachePrefixClientStep";
        return new PipelineReplayTopology(
            "search",
            List.of(
                new PipelineReplayTopology.Step(step, "Prefix", "PrefixService", "one-to-one", 0, false, null, null),
                new PipelineReplayTopology.Step(cacheStep, "ObserveCachePrefix", "ObserveCachePrefixService", "one-to-one", 1, true,
                    "Prefix", "cache")
            ),
            List.of(new PipelineReplayTopology.Transition(
                "Prefix->ObserveCachePrefix",
                step,
                cacheStep,
                "Prefix",
                "ObserveCachePrefix",
                "PrefixService",
                "ObserveCachePrefixService",
                "one-to-one")));
    }

    private PipelineReplayTopology rejectTopology() {
        String step = RejectingStep.class.getName();
        return new PipelineReplayTopology(
            "search",
            List.of(new PipelineReplayTopology.Step(step, "Rejecting", "RejectingService", "one-to-one", 0, false, null, null)),
            List.of());
    }

    private PipelineReplayTopology awaitTopology() {
        String inputStep = "org.pipelineframework.test.InputStep";
        String awaitStep = "org.pipelineframework.test.AwaitProviderStep";
        String resumedStep = "org.pipelineframework.test.ResumedStep";
        return new PipelineReplayTopology(
            "csv-payments",
            List.of(
                new PipelineReplayTopology.Step(inputStep, "Input", "InputService", "one-to-one", 0, false, null, null, "primary", null),
                new PipelineReplayTopology.Step(awaitStep, "AwaitProvider", "AwaitProviderService", "one-to-one", 1, false, null, null, "await", null),
                new PipelineReplayTopology.Step(resumedStep, "Resumed", "ResumedService", "one-to-one", 2, false, null, null, "primary", null)
            ),
            List.of(
                new PipelineReplayTopology.Transition("Input->AwaitProvider", inputStep, awaitStep, "Input", "AwaitProvider",
                    "InputService", "AwaitProviderService", "one-to-one", "primary"),
                new PipelineReplayTopology.Transition("AwaitProvider->Resumed", awaitStep, resumedStep, "AwaitProvider", "Resumed",
                    "AwaitProviderService", "ResumedService", "one-to-one", "primary")
            ));
    }

    private PipelineReplayTopology branchSkipTopology() {
        String step = PhysicalOnlyStep.class.getName();
        return new PipelineReplayTopology(
            "order-routing",
            List.of(new PipelineReplayTopology.Step(step, "PhysicalOnly", "PhysicalOnlyService", "one-to-one", 0, false, null, null)),
            List.of());
    }

    record Payload(String value) {
    }

    record PhysicalPayload(String id) {
    }

    record PhysicalHandled(String id) {
    }

    record DigitalPayload(String id) {
    }

    static final class PaymentStatusEnvelope {
        private final DigitalPayload digital;

        private PaymentStatusEnvelope(DigitalPayload digital) {
            this.digital = digital;
        }

        static PaymentStatusEnvelope digital(String id) {
            return new PaymentStatusEnvelope(new DigitalPayload(id));
        }

        public boolean hasDigital() {
            return digital != null;
        }

        public DigitalPayload getDigital() {
            return digital;
        }
    }

    abstract static class BaseStep implements Configurable {
        private StepConfig config = new StepConfig()
            .retryLimit(2)
            .retryWait(Duration.ofMillis(1))
            .maxBackoff(Duration.ofMillis(5))
            .backpressureBufferCapacity(32)
            .backpressureStrategy("BUFFER")
            .recoverOnFailure(false);

        @Override
        public StepConfig effectiveConfig() {
            return config;
        }

        @Override
        public void initialiseWithConfig(StepConfig config) {
            this.config = config;
        }

        protected void setRecoverOnFailure(boolean recoverOnFailure) {
            this.config = new StepConfig()
                .retryLimit(config.retryLimit())
                .retryWait(config.retryWait())
                .maxBackoff(config.maxBackoff())
                .backpressureBufferCapacity(config.backpressureBufferCapacity())
                .backpressureStrategy(config.backpressureStrategy())
                .recoverOnFailure(recoverOnFailure);
        }
    }

    static final class PrefixStep extends BaseStep implements StepOneToOne<Payload, Payload> {
        @Override
        public Uni<Payload> applyOneToOne(Payload in) {
            return Uni.createFrom().item(new Payload("pref-" + in.value()));
        }
    }

    static final class SplitStep extends BaseStep implements StepOneToMany<Payload, Payload> {
        @Override
        public Multi<Payload> applyOneToMany(Payload in) {
            return Multi.createFrom().items(
                new Payload(in.value() + "|pref-alpha-a"),
                new Payload(in.value() + "|pref-alpha-b"));
        }
    }

    static final class MergeStep extends BaseStep implements StepManyToOne<Payload, Payload> {
        @Override
        public Uni<Payload> applyReduce(Multi<Payload> input) {
            return input.collect().asList()
                .onItem().transform(items -> new Payload(items.get(0).value() + "+" + items.get(1).value()));
        }
    }

    static final class TransformStep extends BaseStep implements StepManyToMany<Payload, Payload> {
        @Override
        public Multi<Payload> applyTransform(Multi<Payload> input) {
            return input.onItem().transform(item -> new Payload("transformed-" + item.value()));
        }
    }

    static final class RetryOnceStep extends BaseStep implements StepOneToOne<Payload, Payload> {
        private final AtomicInteger attempts = new AtomicInteger();

        @Override
        public Uni<Payload> applyOneToOne(Payload in) {
            if (attempts.getAndIncrement() == 0) {
                return Uni.createFrom().failure(new IllegalStateException("retry me"));
            }
            return Uni.createFrom().item(new Payload("retry-" + in.value()));
        }
    }

    static final class AlwaysFailStep extends BaseStep implements StepOneToOne<Payload, Payload> {
        @Override
        public Uni<Payload> applyOneToOne(Payload in) {
            return Uni.createFrom().failure(new IllegalArgumentException("boom"));
        }
    }

    static final class NeverCompletesStep extends BaseStep implements StepOneToOne<Payload, Payload> {
        @Override
        public Uni<Payload> applyOneToOne(Payload in) {
            return Uni.createFrom().nothing();
        }
    }

    static final class NeverCompletesTransformStep extends BaseStep implements StepManyToMany<Payload, Payload> {
        @Override
        public Multi<Payload> applyTransform(Multi<Payload> input) {
            return Multi.createFrom().nothing();
        }
    }

    static final class RejectingStep extends BaseStep implements StepOneToOne<Payload, Payload> {
        RejectingStep() {
            setRecoverOnFailure(true);
        }

        @Override
        public Uni<Payload> applyOneToOne(Payload in) {
            return Uni.createFrom().failure(new IllegalStateException("reject this"));
        }
    }

    static final class PhysicalOnlyStep extends BaseStep implements StepOneToOne<PhysicalPayload, PhysicalHandled> {
        @Override
        public Uni<PhysicalHandled> applyOneToOne(PhysicalPayload in) {
            return Uni.createFrom().item(new PhysicalHandled(in.id()));
        }
    }

    static final class CollectingExporter implements PipelineReplayExporter {
        final List<PipelineExecutionEvent> events = Collections.synchronizedList(new ArrayList<>());
        Long durationMs;
        String status;
        String failureType;
        String failureMessage;
        PipelineReplayRunParameters runParameters;

        @Override
        public void runStarted(
            String runId,
            String pipeline,
            Instant startedAt,
            PipelineReplayRunParameters runParameters,
            PipelineReplayTopology topology
        ) {
            this.runParameters = runParameters;
        }

        @Override
        public void emit(String runId, PipelineExecutionEvent event) {
            events.add(event);
        }

        @Override
        public void runCompleted(
            String runId,
            String pipeline,
            Instant startedAt,
            long durationMs,
            PipelineReplayTopology topology
        ) {
            this.durationMs = durationMs;
            this.status = "completed";
        }

        @Override
        public void runFailed(
            String runId,
            String pipeline,
            Instant startedAt,
            long durationMs,
            PipelineReplayTopology topology,
            Throwable failure) {
            this.durationMs = durationMs;
            this.status = "failed";
            this.failureType = failure == null ? null : failure.getClass().getName();
            this.failureMessage = failure == null ? null : failure.getMessage();
        }
    }

    static class ReplayEnabledPipelineStepConfig implements PipelineStepConfig {
        @Override
        public CallbackConfig callback() { return () -> false; }


        @Override
        public Integer maxRecursiveDepth() {
            return 64;
        }
        private final String replayFilePath;

        ReplayEnabledPipelineStepConfig() {
            this("/tmp/replay.json");
        }

        ReplayEnabledPipelineStepConfig(String replayFilePath) {
            this.replayFilePath = replayFilePath;
        }

        private final PipelineStepConfig.StepConfig defaults = new PipelineStepConfig.StepConfig() {
            @Override
            public Integer retryLimit() {
                return 2;
            }

            @Override
            public Long retryWaitMs() {
                return 1L;
            }

            @Override
            public Boolean recoverOnFailure() {
                return false;
            }

            @Override
            public Long maxBackoff() {
                return 5L;
            }

            @Override
            public Boolean jitter() {
                return false;
            }

            @Override
            public Integer backpressureBufferCapacity() {
                return 32;
            }

            @Override
            public String backpressureStrategy() {
                return "BUFFER";
            }
        };

        @Override
        public PipelineStepConfig.StepConfig defaults() {
            return defaults;
        }

        @Override
        public ParallelismPolicy parallelism() {
            return ParallelismPolicy.AUTO;
        }

        @Override
        public Integer maxConcurrency() {
            return 4;
        }

        @Override
        public AwaitAdmissionConfig awaitAdmission() {
            return new AwaitAdmissionConfig() {
                @Override
                public boolean enabled() {
                    return false;
                }

                @Override
                public String store() {
                    return "in-memory";
                }

                @Override
                public long retryWaitMs() {
                    return 100;
                }
            };
        }

        @Override
        public HealthConfig health() {
            return new HealthConfig() {
                @Override
                public Boolean enabled() {
                    return true;
                }

                @Override
                public Duration startupTimeout() {
                    return Duration.ofMinutes(5);
                }

                @Override
                public String restPath() {
                    return "/q/health";
                }
            };
        }

        @Override
        public CacheConfig cache() {
            return new CacheConfig() {
                @Override
                public Optional<String> provider() {
                    return Optional.empty();
                }

                @Override
                public String policy() {
                    return "prefer-cache";
                }

                @Override
                public Optional<Duration> ttl() {
                    return Optional.empty();
                }

                @Override
                public CaffeineConfig caffeine() {
                    return null;
                }

                @Override
                public RedisConfig redis() {
                    return null;
                }
            };
        }

        @Override
        public TelemetryConfig telemetry() {
            return new TelemetryConfig() {
                @Override
                public Boolean enabled() {
                    return true;
                }

                @Override
                public Optional<String> itemInputType() {
                    return Optional.empty();
                }

                @Override
                public Optional<String> itemOutputType() {
                    return Optional.empty();
                }

                @Override
                public Optional<String> pipelineName() {
                    return Optional.empty();
                }

                @Override
                public TracingConfig tracing() {
                    return new TracingConfig() {
                        @Override
                        public Boolean enabled() {
                            return true;
                        }

                        @Override
                        public Boolean perItem() {
                            return true;
                        }

                        @Override
                        public Boolean clientSpansForce() {
                            return false;
                        }

                        @Override
                        public Optional<String> clientSpansAllowlist() {
                            return Optional.empty();
                        }
                    };
                }

                @Override
                public MetricsConfig metrics() {
                    return () -> true;
                }

                @Override
                public ReplayConfig replay() {
                    return new ReplayConfig() {
                        @Override
                        public Boolean enabled() {
                            return true;
                        }

                        @Override
                        public String exporter() {
                            return "file";
                        }

                        @Override
                        public Optional<String> filePath() {
                            return Optional.of(replayFilePath);
                        }
                    };
                }
            };
        }

        @Override
        public KillSwitchConfig killSwitch() {
            return () -> new RetryAmplificationGuardConfig() {
                @Override
                public Boolean enabled() {
                    return false;
                }

                @Override
                public Duration window() {
                    return Duration.ofSeconds(30);
                }

                @Override
                public Double inflightSlopeThreshold() {
                    return 10d;
                }

                @Override
                public RetryAmplificationGuardMode mode() {
                    return RetryAmplificationGuardMode.FAIL_FAST;
                }

                @Override
                public Integer sustainSamples() {
                    return 3;
                }
            };
        }

        @Override
        public Map<String, PipelineStepConfig.StepConfig> step() {
            return Map.of();
        }

        @Override
        public Map<String, ModuleConfig> module() {
            return Map.of();
        }

        @Override
        public ClientConfig client() {
            return new ClientConfig() {
                @Override
                public Optional<Integer> basePort() {
                    return Optional.empty();
                }

                @Override
                public Optional<String> tlsConfigurationName() {
                    return Optional.empty();
                }
            };
        }
    }

    static final class ReplayDisabledPipelineStepConfig extends ReplayEnabledPipelineStepConfig {
        ReplayDisabledPipelineStepConfig(String replayFilePath) {
            super(replayFilePath);
        }

        @Override
        public TelemetryConfig telemetry() {
            TelemetryConfig delegate = super.telemetry();
            return new TelemetryConfig() {
                @Override
                public Boolean enabled() {
                    return delegate.enabled();
                }

                @Override
                public Optional<String> itemInputType() {
                    return delegate.itemInputType();
                }

                @Override
                public Optional<String> itemOutputType() {
                    return delegate.itemOutputType();
                }

                @Override
                public Optional<String> pipelineName() {
                    return delegate.pipelineName();
                }

                @Override
                public TracingConfig tracing() {
                    return delegate.tracing();
                }

                @Override
                public MetricsConfig metrics() {
                    return delegate.metrics();
                }

                @Override
                public ReplayConfig replay() {
                    return new ReplayConfig() {
                        @Override
                        public Boolean enabled() {
                            return false;
                        }

                        @Override
                        public String exporter() {
                            return "file";
                        }

                        @Override
                        public Optional<String> filePath() {
                            return delegate.replay().filePath();
                        }
                    };
                }
            };
        }
    }

    static final class ReplayMissingPrerequisitesPipelineStepConfig extends ReplayEnabledPipelineStepConfig {
        ReplayMissingPrerequisitesPipelineStepConfig(String replayFilePath) {
            super(replayFilePath);
        }

        @Override
        public TelemetryConfig telemetry() {
            TelemetryConfig delegate = super.telemetry();
            return new TelemetryConfig() {
                @Override
                public Boolean enabled() {
                    return delegate.enabled();
                }

                @Override
                public Optional<String> itemInputType() {
                    return delegate.itemInputType();
                }

                @Override
                public Optional<String> itemOutputType() {
                    return delegate.itemOutputType();
                }

                @Override
                public Optional<String> pipelineName() {
                    return delegate.pipelineName();
                }

                @Override
                public TracingConfig tracing() {
                    return new TracingConfig() {
                        @Override
                        public Boolean enabled() {
                            return true;
                        }

                        @Override
                        public Boolean perItem() {
                            return false;
                        }

                        @Override
                        public Boolean clientSpansForce() {
                            return false;
                        }

                        @Override
                        public Optional<String> clientSpansAllowlist() {
                            return Optional.empty();
                        }
                    };
                }

                @Override
                public MetricsConfig metrics() {
                    return delegate.metrics();
                }

                @Override
                public ReplayConfig replay() {
                    return delegate.replay();
                }
            };
        }
    }

    private static String findParameterValue(PipelineReplayRunParameters runParameters, String key) {
        return runParameters.sections().stream()
            .flatMap(section -> section.entries().stream())
            .filter(entry -> key.equals(entry.key()))
            .map(entry -> entry.value())
            .findFirst()
            .orElseThrow(() -> new AssertionError("Missing replay parameter: " + key));
    }

}
