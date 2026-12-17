package org.pipelineframework.event;

import java.util.Objects;
import java.util.Optional;
import org.pipelineframework.connector.InboundEventDisposition;
import org.pipelineframework.orchestrator.dto.RunAsyncAcceptedDto;

/** Result of one transport-neutral inbound event trigger admission attempt. */
public record InboundEventAdmissionResult(
    InboundEventDisposition disposition,
    int acknowledgementStatus,
    Optional<RunAsyncAcceptedDto> accepted
) {
    public InboundEventAdmissionResult {
        disposition = Objects.requireNonNull(disposition, "disposition");
        accepted = Objects.requireNonNull(accepted, "accepted");
    }

    public static InboundEventAdmissionResult accepted(int status, RunAsyncAcceptedDto dto) {
        return new InboundEventAdmissionResult(InboundEventDisposition.ACCEPTED, status, Optional.of(dto));
    }

    public static InboundEventAdmissionResult duplicate(int status, RunAsyncAcceptedDto dto) {
        return new InboundEventAdmissionResult(InboundEventDisposition.DUPLICATE, status, Optional.of(dto));
    }

    public static InboundEventAdmissionResult unauthenticated() {
        return new InboundEventAdmissionResult(InboundEventDisposition.REJECTED_UNAUTHENTICATED, 401, Optional.empty());
    }

    public static InboundEventAdmissionResult invalid() {
        return new InboundEventAdmissionResult(InboundEventDisposition.REJECTED_INVALID, 400, Optional.empty());
    }

    public static InboundEventAdmissionResult unavailable() {
        return new InboundEventAdmissionResult(InboundEventDisposition.TEMPORARILY_UNAVAILABLE, 503, Optional.empty());
    }
}
