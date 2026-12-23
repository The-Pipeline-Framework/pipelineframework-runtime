package org.pipelineframework.command;

/**
 * Thrown when a Command effect transition targets a {@code commandId} that does not exist in storage.
 *
 * <p>Extends {@link CommandEffectStoreException} for direct-store compatibility while letting the
 * Coordinator endpoint distinguish absent records (HTTP 404) from storage outages (HTTP 503).</p>
 */
public class CommandEffectNotFoundException extends CommandEffectStoreException {
    public CommandEffectNotFoundException(String message) {
        super(message);
    }
}
