package org.pipelineframework.command;

/**
 * Thrown when a Command effect payload or recovery binding violates the durable Command contract.
 *
 * <p>Extends {@link CommandEffectStoreException} for direct-store compatibility while letting the
 * Coordinator endpoint distinguish client/contract validation failures (HTTP 400) from storage
 * outages (HTTP 503).</p>
 */
public class CommandEffectValidationException extends CommandEffectStoreException {
    public CommandEffectValidationException(String message) {
        super(message);
    }

    public CommandEffectValidationException(String message, Throwable cause) {
        super(message, cause);
    }
}
