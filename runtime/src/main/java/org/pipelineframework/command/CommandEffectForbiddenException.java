package org.pipelineframework.command;

/**
 * Thrown when an authenticated worker attempts to mutate a Command effect whose recorded
 * recovery authority belongs to a different pipeline, contract, or release scope.
 *
 * <p>Extends {@link CommandEffectStoreException} while letting {@code RestCommandEffectResource}
 * map scope violations strictly to HTTP 403 Forbidden rather than 503.</p>
 */
public class CommandEffectForbiddenException extends CommandEffectStoreException {
    public CommandEffectForbiddenException(String message) {
        super(message);
    }
}
