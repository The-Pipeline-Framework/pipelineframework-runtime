package org.pipelineframework.awaitable;

/** Result returned by a Connector provider callback ingress handler. */
public sealed interface ProviderCallbackIngressResult
    permits ProviderCallbackIngressResult.Accepted,
        ProviderCallbackIngressResult.Rejected,
        ProviderCallbackIngressResult.Unavailable {

    record Accepted(int status) implements ProviderCallbackIngressResult {
        public Accepted {
            if (status < 200 || status >= 300) {
                throw new IllegalArgumentException("accepted callback status must be 2xx: " + status);
            }
        }
    }

    record Rejected() implements ProviderCallbackIngressResult { }

    record Unavailable() implements ProviderCallbackIngressResult { }

    static Accepted accepted(int status) {
        return new Accepted(status);
    }

    static Rejected rejected() {
        return new Rejected();
    }

    static Unavailable unavailable() {
        return new Unavailable();
    }
}
