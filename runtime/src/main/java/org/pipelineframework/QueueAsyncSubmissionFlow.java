package org.pipelineframework;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

import io.smallrye.mutiny.Uni;
import jakarta.ws.rs.BadRequestException;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionDecision;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionException;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy;
import org.pipelineframework.orchestrator.CreateExecutionResult;
import org.pipelineframework.orchestrator.ExecutionAdmissionIntent;
import org.pipelineframework.orchestrator.ExecutionCreateCommand;
import org.pipelineframework.orchestrator.ExecutionInputShape;
import org.pipelineframework.orchestrator.ExecutionInputSnapshot;
import org.pipelineframework.orchestrator.ExecutionResultShape;
import org.pipelineframework.orchestrator.ExecutionResultShapeResolver;
import org.pipelineframework.orchestrator.ExecutionStateStore;
import org.pipelineframework.orchestrator.ExecutionWorkItem;
import org.pipelineframework.orchestrator.NativeExecutionAdmissionStore;
import org.pipelineframework.orchestrator.OrchestratorMode;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.WorkDispatcher;
import org.pipelineframework.orchestrator.controlplane.SegmentBoundaryLedger;
import org.pipelineframework.orchestrator.dto.RunAsyncAcceptedDto;
import org.pipelineframework.context.PipelineContext;
import org.pipelineframework.context.PipelineContextHolder;

class QueueAsyncSubmissionFlow {

  private final PipelineOrchestratorConfig orchestratorConfig;
  private final ExecutionInputPolicy executionInputPolicy;
  private final ExecutionResultShapeResolver executionResultShapeResolver;
  private final ExecutionStateStore executionStateStore;
  private final WorkDispatcher workDispatcher;
  private final ControlPlaneAdmissionPolicy admissionPolicy;
  private final Supplier<String> pipelineId;
  private final Supplier<String> contractVersion;
  private final Supplier<String> releaseVersion;
  private final Supplier<SegmentBoundaryLedger> segmentBoundaryLedger;
  private final Function<PipelineRunSubmission, Uni<Void>> releaseActivation;
  private final Function<PipelineRunSubmission, Uni<Optional<PipelinePagingPlan>>> pagingPlan;
  private final Function<ExecutionCreateCommand, Uni<ExecutionCreateCommand>> dispatchPin;
  private final org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder stepUsageRecorder;

  QueueAsyncSubmissionFlow(
      PipelineOrchestratorConfig orchestratorConfig,
      ExecutionInputPolicy executionInputPolicy,
      ExecutionResultShapeResolver executionResultShapeResolver,
      ExecutionStateStore executionStateStore,
      WorkDispatcher workDispatcher,
      ControlPlaneAdmissionPolicy admissionPolicy,
      Supplier<String> pipelineId,
      Supplier<String> contractVersion,
      Supplier<String> releaseVersion,
      Supplier<SegmentBoundaryLedger> segmentBoundaryLedger) {
    this(
        orchestratorConfig,
        executionInputPolicy,
        executionResultShapeResolver,
        executionStateStore,
        workDispatcher,
        admissionPolicy,
        pipelineId,
        contractVersion,
        releaseVersion,
        segmentBoundaryLedger,
        ignored -> Uni.createFrom().voidItem(),
        ignored -> Uni.createFrom().item(Optional.empty()));
  }

  QueueAsyncSubmissionFlow(
      PipelineOrchestratorConfig orchestratorConfig,
      ExecutionInputPolicy executionInputPolicy,
      ExecutionResultShapeResolver executionResultShapeResolver,
      ExecutionStateStore executionStateStore,
      WorkDispatcher workDispatcher,
      ControlPlaneAdmissionPolicy admissionPolicy,
      Supplier<String> pipelineId,
      Supplier<String> contractVersion,
      Supplier<String> releaseVersion,
      Supplier<SegmentBoundaryLedger> segmentBoundaryLedger,
      Function<PipelineRunSubmission, Uni<Void>> releaseActivation) {
    this(orchestratorConfig, executionInputPolicy, executionResultShapeResolver, executionStateStore,
        workDispatcher, admissionPolicy, pipelineId, contractVersion, releaseVersion,
        segmentBoundaryLedger, releaseActivation, ignored -> Uni.createFrom().item(Optional.empty()));
  }

  QueueAsyncSubmissionFlow(
      PipelineOrchestratorConfig orchestratorConfig,
      ExecutionInputPolicy executionInputPolicy,
      ExecutionResultShapeResolver executionResultShapeResolver,
      ExecutionStateStore executionStateStore,
      WorkDispatcher workDispatcher,
      ControlPlaneAdmissionPolicy admissionPolicy,
      Supplier<String> pipelineId,
      Supplier<String> contractVersion,
      Supplier<String> releaseVersion,
      Supplier<SegmentBoundaryLedger> segmentBoundaryLedger,
      Function<PipelineRunSubmission, Uni<Void>> releaseActivation,
      Function<PipelineRunSubmission, Uni<Optional<PipelinePagingPlan>>> pagingPlan) {
    this(orchestratorConfig, executionInputPolicy, executionResultShapeResolver, executionStateStore,
        workDispatcher, admissionPolicy, pipelineId, contractVersion, releaseVersion,
        segmentBoundaryLedger, releaseActivation, pagingPlan, command -> Uni.createFrom().item(command));
  }

  QueueAsyncSubmissionFlow(PipelineOrchestratorConfig orchestratorConfig,
      ExecutionInputPolicy executionInputPolicy, ExecutionResultShapeResolver executionResultShapeResolver,
      ExecutionStateStore executionStateStore, WorkDispatcher workDispatcher,
      ControlPlaneAdmissionPolicy admissionPolicy, Supplier<String> pipelineId,
      Supplier<String> contractVersion, Supplier<String> releaseVersion,
      Supplier<SegmentBoundaryLedger> segmentBoundaryLedger,
      Function<PipelineRunSubmission, Uni<Void>> releaseActivation,
      Function<PipelineRunSubmission, Uni<Optional<PipelinePagingPlan>>> pagingPlan,
      Function<ExecutionCreateCommand, Uni<ExecutionCreateCommand>> dispatchPin) {
    this(orchestratorConfig, executionInputPolicy, executionResultShapeResolver, executionStateStore,
        workDispatcher, admissionPolicy, pipelineId, contractVersion, releaseVersion,
        segmentBoundaryLedger, releaseActivation, pagingPlan, dispatchPin, null);
  }

  QueueAsyncSubmissionFlow(PipelineOrchestratorConfig orchestratorConfig,
      ExecutionInputPolicy executionInputPolicy, ExecutionResultShapeResolver executionResultShapeResolver,
      ExecutionStateStore executionStateStore, WorkDispatcher workDispatcher,
      ControlPlaneAdmissionPolicy admissionPolicy, Supplier<String> pipelineId,
      Supplier<String> contractVersion, Supplier<String> releaseVersion,
      Supplier<SegmentBoundaryLedger> segmentBoundaryLedger,
      Function<PipelineRunSubmission, Uni<Void>> releaseActivation,
      Function<PipelineRunSubmission, Uni<Optional<PipelinePagingPlan>>> pagingPlan,
      Function<ExecutionCreateCommand, Uni<ExecutionCreateCommand>> dispatchPin,
      org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder stepUsageRecorder) {
    this.dispatchPin = Objects.requireNonNull(dispatchPin, "dispatchPin");
    this.stepUsageRecorder = stepUsageRecorder;
    this.orchestratorConfig = Objects.requireNonNull(orchestratorConfig, "orchestratorConfig must not be null");
    this.executionInputPolicy = Objects.requireNonNull(executionInputPolicy, "executionInputPolicy must not be null");
    this.executionResultShapeResolver =
        Objects.requireNonNull(executionResultShapeResolver, "executionResultShapeResolver must not be null");
    this.executionStateStore = Objects.requireNonNull(executionStateStore, "executionStateStore must not be null");
    this.workDispatcher = Objects.requireNonNull(workDispatcher, "workDispatcher must not be null");
    this.admissionPolicy = Objects.requireNonNull(admissionPolicy, "admissionPolicy must not be null");
    this.pipelineId = Objects.requireNonNull(pipelineId, "pipelineId must not be null");
    this.contractVersion = Objects.requireNonNull(contractVersion, "contractVersion must not be null");
    this.releaseVersion = Objects.requireNonNull(releaseVersion, "releaseVersion must not be null");
    this.segmentBoundaryLedger =
        Objects.requireNonNull(segmentBoundaryLedger, "segmentBoundaryLedger must not be null");
    this.releaseActivation = Objects.requireNonNull(releaseActivation, "releaseActivation must not be null");
    this.pagingPlan = Objects.requireNonNull(pagingPlan, "pagingPlan must not be null");
  }

  Uni<RunAsyncAcceptedDto> submit(
      Object input,
      String tenantId,
      String idempotencyKey,
      boolean outputStreaming) {
    return submit(
        input,
        tenantId,
        idempotencyKey,
        outputStreaming,
        pipelineId.get(),
        contractVersion.get(),
        releaseVersion.get());
  }

  Uni<RunAsyncAcceptedDto> submit(
      Object input,
      String tenantId,
      String idempotencyKey,
      boolean outputStreaming,
      String pipelineId,
      String contractVersion,
      String releaseVersion) {
    PipelineContext pipelineContext = PipelineContextHolder.get();
    return Uni.createFrom().deferred(() -> {
      Optional<RuntimeException> guardFailure = guardSubmission(outputStreaming);
      if (guardFailure.isPresent()) {
        return Uni.createFrom().failure(guardFailure.get());
      }
      Object executionInput = executionInputPolicy.normalizeExecutionInput(input);
      RuntimeException inputFailure = executionInputPolicy.validateInputShape(executionInput);
      if (inputFailure != null) {
        return Uni.createFrom().failure(inputFailure);
      }
      PipelineRunSubmission submission = new PipelineRunSubmission(
          executionInputPolicy.normalizeTenant(tenantId),
          tenantId != null && !tenantId.isBlank(),
          pipelineId,
          contractVersion,
          releaseVersion,
          idempotencyKey,
          outputStreaming);
      return admissionFailureAsync(submission).chain(admissionFailure -> {
        if (admissionFailure.isPresent()) {
          return Uni.createFrom().failure(admissionFailure.get());
        }
        long now = System.currentTimeMillis();
        long ttlEpochS = ttlEpochS(now);
        return releaseActivation.apply(submission)
            .chain(() -> executionInputPolicy.resolveExecutionInputPayload(executionInput, pipelineContext))
            .onItem().transformToUni(snapshot -> createCommand(submission, snapshot, now, ttlEpochS))
            .chain(command -> dispatchPin.apply(command))
            .onItem().transformToUni(command -> executionStateStore.createOrGetExecution(command)
                .onItem().transformToUni(created -> accept(created, command, now)));
      });
    });
  }

  private Optional<RuntimeException> guardSubmission(boolean outputStreaming) {
    if (orchestratorConfig.mode() != OrchestratorMode.QUEUE_ASYNC) {
      return Optional.of(new IllegalStateException(
          "Async queue mode is disabled. Set pipeline.orchestrator.mode=QUEUE_ASYNC."));
    }
    if (outputStreaming) {
      return Optional.of(new IllegalStateException(
          "Async queue mode does not support streaming pipeline outputs yet."));
    }
    return Optional.empty();
  }

  Uni<org.pipelineframework.orchestrator.ExecutionAdmissionResult> admit(
      Object input, ExecutionAdmissionIntent intent,
      org.pipelineframework.orchestrator.release.PipelineReleaseEvidence evidence,
      NativeExecutionAdmissionStore nativeStore) {
    PipelineContext context = PipelineContextHolder.get();
    return Uni.createFrom().deferred(() -> {
      var guard = guardSubmission(intent.outputStreaming());
      if (guard.isPresent()) {
        return Uni.createFrom().failure(guard.get());
      }
      var submission = new PipelineRunSubmission(intent.tenantId(), true, intent.pipelineId(),
          intent.contractVersion(), intent.releaseVersion(), intent.clientKey(), intent.outputStreaming());
      return admissionFailureAsync(submission).chain(rejected -> {
        if (rejected.isPresent()) {
          return Uni.createFrom().failure(rejected.get());
        }
        long now = System.currentTimeMillis();
        // Expected Release admission is not activation and must not execute the local activation hook.
        return admittedInputSnapshot(input, context)
            .flatMap(snapshot -> createCommand(submission, snapshot, now, ttlEpochS(now)))
            .chain(command -> dispatchPin.apply(command))
            .flatMap(command -> {
              var wrapper = new org.pipelineframework.orchestrator.ExecutionAdmissionCreateCommand(command, intent,
                  evidence.metadataFingerprint(), evidence.primaryArtifactId(), evidence.primaryArtifactDigest());
              return nativeStore.createOrGetNativeAdmittedExecution(wrapper, evidence).flatMap(result -> {
                if (!result.newlyCreated()) {
                  return Uni.createFrom().item(result);
                }
                return accept(result.creation().orElseThrow(), command, now).replaceWith(result);
              });
            });
      });
    });
  }

  private Uni<ExecutionInputSnapshot> admittedInputSnapshot(Object input, PipelineContext context) {
    Object executionInput = executionInputPolicy.normalizeExecutionInput(input);
    RuntimeException inputFailure = executionInputPolicy.validateInputShape(executionInput);
    if (inputFailure != null) {
      return Uni.createFrom().failure(inputFailure);
    }
    return executionInputPolicy.resolveExecutionInputPayload(executionInput, context);
  }

  private Uni<ExecutionCreateCommand> createCommand(
      PipelineRunSubmission submission,
      ExecutionInputSnapshot snapshot,
      long now,
      long ttlEpochS) {
    return ingressPayloadCapBytesAsync(submission.tenantId()).chain(ingressCap -> {
      if (ingressCap > 0 && snapshot != null && snapshot.payload() != null) {
        long payloadBytes = estimateIngressPayloadBytes(snapshot.payload());
        if (payloadBytes > ingressCap) {
          return Uni.createFrom().failure(
              new org.pipelineframework.orchestrator.TransitionPayloadTooLargeException(
                  "ingress", payloadBytes, ingressCap));
        }
      }
      return buildExecutionCommand(submission, snapshot, now, ttlEpochS);
    });
  }

  private Uni<ExecutionCreateCommand> buildExecutionCommand(
      PipelineRunSubmission submission,
      ExecutionInputSnapshot snapshot,
      long now,
      long ttlEpochS) {
    String executionKey;
    try {
      executionKey = executionInputPolicy.resolveExecutionKey(
          submission.tenantId(), snapshot.payload(), submission.idempotencyKey());
    } catch (IllegalArgumentException e) {
      return Uni.createFrom().failure(new BadRequestException(e.getMessage()));
    }
    try {
      boolean serialized = orchestratorConfig.controlPlane() != null
          && orchestratorConfig.controlPlane().payloadMaterialization()
              == PipelineOrchestratorConfig.ControlPlaneConfig.PayloadMaterialization.SERIALIZED;
      Uni<ExecutionResultShape> shape = serialized
          ? executionResultShapeResolver.resolvePinned(submission.tenantId(), submission.pipelineId(),
              submission.contractVersion(), submission.releaseVersion())
          : Uni.createFrom().item(executionResultShapeResolver.resolve());
      return shape.chain(resultShape -> pagingPlan.apply(submission)
          .onItem().transform(plan -> {
            if (plan.isPresent() && !executionStateStore.supportsPagedProgress()) {
              throw new IllegalStateException("ExecutionStateStore(" + executionStateStore.providerName()
                  + ") does not support fenced paged progress");
            }
            return new PipelineRunSubmissionPlan(submission, snapshot, executionKey, resultShape, plan, now, ttlEpochS)
                .createCommand();
          }));
    } catch (IllegalArgumentException e) {
      return Uni.createFrom().failure(new BadRequestException(e.getMessage()));
    }
  }

  private Uni<RunAsyncAcceptedDto> accept(
      CreateExecutionResult created,
      ExecutionCreateCommand command,
      long now) {
    Uni<Void> recordSubmitted = created.duplicate()
        ? Uni.createFrom().voidItem()
        : segmentBoundaryLedger.get().recordRunSubmitted(created, command, now);
    Uni<Void> enqueue = created.duplicate()
        ? Uni.createFrom().voidItem()
        : workDispatcher.enqueueNow(new ExecutionWorkItem(
            created.record().tenantId(),
            created.record().executionId()));
    return recordSubmitted
        .chain(() -> enqueue)
        .onItem().transform(ignored -> new RunAcceptance(created, now).toDto());
  }

  private Uni<Optional<RuntimeException>> admissionFailureAsync(PipelineRunSubmission submission) {
    return ControlPlaneAdmissionPolicy.admitOrFallback(admissionPolicy, submission.admissionRequest())
        .map(decision -> decision.allowed()
            ? Optional.empty()
            : Optional.of(new ControlPlaneAdmissionException(decision)));
  }

  private Uni<Integer> ingressPayloadCapBytesAsync(String tenantId) {
    if (stepUsageRecorder == null) {
      return Uni.createFrom().item(0);
    }
    return stepUsageRecorder.effectiveMaxTransitionPayloadBytesAsync(tenantId)
        .map(cap -> Math.max(0, cap));
  }

  private static long estimateIngressPayloadBytes(Object payload) {
    if (payload instanceof String text) {
      return text.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
    }
    if (payload instanceof byte[] bytes) {
      return bytes.length;
    }
    if (payload instanceof org.pipelineframework.orchestrator.SerializedTransitionPayload serialized) {
      return serialized.payload() == null
          ? 0L
          : serialized.payload().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
    }
    try {
      return org.pipelineframework.config.pipeline.PipelineJson.mapper()
          .writeValueAsBytes(payload).length;
    } catch (RuntimeException ignored) {
      return String.valueOf(payload).getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
    }
  }

  private long ttlEpochS(long nowEpochMs) {
    return Instant.ofEpochMilli(nowEpochMs)
        .plus(Duration.ofDays(Math.max(1, orchestratorConfig.executionTtlDays())))
        .getEpochSecond();
  }
}
