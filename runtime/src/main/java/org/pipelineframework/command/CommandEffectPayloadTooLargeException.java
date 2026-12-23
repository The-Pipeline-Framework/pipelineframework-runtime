package org.pipelineframework.command;

/**
 * A durable Command effect payload or revision exceeded the configured store or control-plane byte budget.
 */
public final class CommandEffectPayloadTooLargeException extends CommandEffectStoreException {

    public CommandEffectPayloadTooLargeException(String message) {
        super(message);
    }

    public CommandEffectPayloadTooLargeException(String message, Throwable cause) {
        super(message, cause);
    }
}
