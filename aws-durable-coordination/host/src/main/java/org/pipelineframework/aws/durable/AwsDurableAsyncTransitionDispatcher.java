package org.pipelineframework.aws.durable;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import io.smallrye.mutiny.Uni;
import org.pipelineframework.awaitable.admission.AwaitAdmissionReservation;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.orchestrator.AsyncTransitionDispatchEnvelope;
import org.pipelineframework.orchestrator.AsyncTransitionDispatchRecord;
import org.pipelineframework.orchestrator.AsyncTransitionDispatchStore;
import org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder;
import org.pipelineframework.orchestrator.LocalControlPlaneAdmissionPolicy;
import org.pipelineframework.orchestrator.RemoteTransitionOutcomeUnknownException;
import org.pipelineframework.orchestrator.RestTransitionWorkerProtocol;
import org.pipelineframework.orchestrator.TransitionCommandEnvelope;
import org.pipelineframework.orchestrator.TransitionPayloadTooLargeException;
import org.pipelineframework.orchestrator.TransitionWorkerSignature;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.lambda.LambdaClient;
import software.amazon.awssdk.services.lambda.model.InvocationType;
import software.amazon.awssdk.services.lambda.model.InvokeRequest;
import software.amazon.awssdk.services.lambda.model.InvokeResponse;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/**
 * Asynchronous Coordinator → Worker step dispatcher using AWS Lambda {@code Invoke(EVENT)}.
 *
 * <p>Decouples Coordinator invocation hold time from worker execution duration by:
 * <ol>
 *   <li>Enforcing request payload byte bounds;</li>
 *   <li>Acquiring a decoupled distributed concurrency reservation keyed by {@code transitionKey};</li>
 *   <li>Persisting an immutable pre-send {@link AsyncTransitionDispatchRecord} fence (failing closed with
 *       {@link RemoteTransitionOutcomeUnknownException} on duplicate attempt, preserving ADR-0014);</li>
 *   <li>Invoking the pinned Worker Lambda alias with {@link InvocationType#EVENT} (paired with
 *       {@code MaximumRetryAttempts: 0} so AWS Lambda never silently retries).</li>
 * </ol>
 */
public final class AwsDurableAsyncTransitionDispatcher {

    private static final ObjectMapper JSON = PipelineJson.mapper();

    private final LambdaClient lambdaClient;
    private final AsyncTransitionDispatchStore dispatchStore;
    private final CoordinatorStepUsageRecorder stepUsageRecorder;
    private final LocalControlPlaneAdmissionPolicy admissionPolicy;

    public AwsDurableAsyncTransitionDispatcher(
        LambdaClient lambdaClient,
        AsyncTransitionDispatchStore dispatchStore,
        CoordinatorStepUsageRecorder stepUsageRecorder,
        LocalControlPlaneAdmissionPolicy admissionPolicy
    ) {
        this.lambdaClient = Objects.requireNonNull(lambdaClient, "lambdaClient must not be null");
        this.dispatchStore = Objects.requireNonNull(dispatchStore, "dispatchStore must not be null");
        this.stepUsageRecorder = stepUsageRecorder;
        this.admissionPolicy = admissionPolicy;
    }

    public Uni<AsyncTransitionDispatchRecord> dispatch(
        TransitionCommandEnvelope command,
        String workerFunctionArn,
        String callbackUrl,
        String workerId,
        String entryId,
        String sharedSecret,
        long stepTimeoutMs,
        OptionalInt declaredWorkerMemoryMb
    ) {
        Objects.requireNonNull(command, "command must not be null");
        Objects.requireNonNull(workerFunctionArn, "workerFunctionArn must not be null");
        Objects.requireNonNull(callbackUrl, "callbackUrl must not be null");
        Objects.requireNonNull(workerId, "workerId must not be null");
        Objects.requireNonNull(entryId, "entryId must not be null");
        Objects.requireNonNull(sharedSecret, "sharedSecret must not be null");
        if (stepTimeoutMs <= 0L) {
            throw new IllegalArgumentException("stepTimeoutMs must be positive");
        }
        return Uni.createFrom().deferred(() -> {
            byte[] commandBytes = encodeJson(command);
            int payloadCap = stepUsageRecorder == null
                ? 0
                : stepUsageRecorder.effectiveMaxTransitionPayloadBytes(command.tenantId());
            if (payloadCap > 0 && commandBytes.length > payloadCap) {
                return Uni.createFrom().failure(
                    new TransitionPayloadTooLargeException("dispatch", commandBytes.length, payloadCap));
            }
            long now = System.currentTimeMillis();
            long deadline = now + stepTimeoutMs;
            String dispatchId = UUID.randomUUID().toString();
            Optional<AwaitAdmissionReservation> reservation = admissionPolicy == null
                ? Optional.empty()
                : admissionPolicy.acquireDecoupledDistributedReservation(
                    command.tenantId(), command.executionId(), command.transitionKey() + ":" + dispatchId);
            AsyncTransitionDispatchRecord record = new AsyncTransitionDispatchRecord(
                dispatchId,
                command.tenantId(),
                command.executionId(),
                command.pipelineId(),
                command.contractVersion(),
                command.releaseVersion(),
                command.executionVersion(),
                command.currentStepIndex(),
                command.attempt(),
                command.transitionKey(),
                workerId,
                entryId,
                now,
                deadline,
                declaredWorkerMemoryMb == null ? OptionalInt.empty() : declaredWorkerMemoryMb,
                commandBytes.length,
                reservation,
                false,
                Optional.empty());
            return dispatchStore.reserveDispatch(record)
                .onFailure().invoke(() -> releaseReservationIfPresent(reservation))
                .chain(reserved -> {
                if (!reserved) {
                    releaseReservationIfPresent(reservation);
                    return Uni.createFrom().failure(new RemoteTransitionOutcomeUnknownException(
                        "lambda-async",
                        workerFunctionArn,
                        0L,
                        stepTimeoutMs,
                        new IllegalStateException(
                            "Pre-send async dispatch fence already exists for transitionKey "
                                + command.transitionKey())));
                }
                String timestamp = Instant.ofEpochMilli(now).toString();
                String nonce = UUID.randomUUID().toString();
                String signature = TransitionWorkerSignature.sign(
                    sharedSecret,
                    RestTransitionWorkerProtocol.EXECUTE_METHOD,
                    RestTransitionWorkerProtocol.EXECUTE_PATH,
                    timestamp,
                    nonce,
                    commandBytes);
                AsyncTransitionDispatchEnvelope envelope = new AsyncTransitionDispatchEnvelope(
                    AsyncTransitionDispatchEnvelope.CURRENT_PROTOCOL_VERSION,
                    dispatchId,
                    callbackUrl,
                    workerId,
                    entryId,
                    now,
                    deadline,
                    timestamp,
                    nonce,
                    signature,
                    command);
                byte[] invokePayload = encodeJson(envelope);
                InvokeResponse response = lambdaClient.invoke(InvokeRequest.builder()
                    .functionName(workerFunctionArn)
                    .invocationType(InvocationType.EVENT)
                    .payload(SdkBytes.fromByteArray(invokePayload))
                    .build());
                int statusCode = response.statusCode();
                if (statusCode < 200 || statusCode >= 300) {
                    return Uni.createFrom().failure(new IllegalStateException(
                        "Async worker Lambda Invoke(EVENT) returned HTTP " + statusCode));
                }
                return Uni.createFrom().item(record);
            });
        });
    }

    private void releaseReservationIfPresent(Optional<AwaitAdmissionReservation> reservation) {
        if (admissionPolicy != null && reservation != null && reservation.isPresent()) {
            admissionPolicy.releaseDecoupledDistributedReservation(reservation.get());
        }
    }

    private static byte[] encodeJson(Object value) {
        try {
            return JSON.writeValueAsBytes(value);
        } catch (JacksonException failure) {
            throw new IllegalStateException("Failed encoding async transition payload", failure);
        }
    }
}
