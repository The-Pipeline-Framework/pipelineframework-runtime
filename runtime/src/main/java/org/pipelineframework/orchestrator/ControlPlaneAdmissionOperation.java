package org.pipelineframework.orchestrator;

/**
 * Control-plane operation subject to local admission policy.
 */
public enum ControlPlaneAdmissionOperation {
    SUBMIT_EXECUTION,
    GET_EXECUTION_STATUS,
    GET_EXECUTION_RESULT,
    REDRIVE_EXECUTION,
    CANCEL_EXECUTION,
    QUERY_PENDING_AWAIT,
    READ_AWAIT_SEMANTIC_CHECKPOINT,
    COMPLETE_AWAIT,
    PROCESS_WORK_ITEM
}
