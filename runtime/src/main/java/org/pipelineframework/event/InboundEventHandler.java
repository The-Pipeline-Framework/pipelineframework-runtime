package org.pipelineframework.event;

import io.smallrye.mutiny.Uni;
import org.pipelineframework.orchestrator.dto.RunAsyncAcceptedDto;

/**
 * Generated CDI admission handler for a pipeline declaring an {@code input.event} trigger boundary.
 */
public interface InboundEventHandler {
    InboundEventSelection selection();

    Uni<RunAsyncAcceptedDto> admit(Object canonicalPayload, String tenantId, String idempotencyKey);
}
