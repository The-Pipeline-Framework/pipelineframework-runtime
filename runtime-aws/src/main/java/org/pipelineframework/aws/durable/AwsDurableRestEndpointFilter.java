package org.pipelineframework.aws.durable;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.container.PreMatching;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.Provider;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.pipelineframework.awaitable.RestAwaitLifecycleProtocol;
import org.pipelineframework.command.RestCommandEffectProtocol;
import org.pipelineframework.orchestrator.RestTransitionWorkerProtocol;

/** Limits each dedicated Lambda HTTP assembly to its authenticated transport routes. */
@Provider
@PreMatching
@ApplicationScoped
public class AwsDurableRestEndpointFilter implements ContainerRequestFilter {
    private static final Set<String> WORKER_POSTS = Set.of(
        RestTransitionWorkerProtocol.EXECUTE_PATH, RestTransitionWorkerProtocol.AWAIT_VALUE_OPERATION_PATH);
    private static final Set<String> LIFECYCLE_POSTS = lifecyclePosts();

    private static Set<String> lifecyclePosts() {
        var paths = new HashSet<String>(Set.of(
            RestAwaitLifecycleProtocol.REGISTRATION_PATH, RestAwaitLifecycleProtocol.DISPATCH_CLAIM_PATH,
            RestAwaitLifecycleProtocol.REPORT_PATH, RestAwaitLifecycleProtocol.UNIT_PREPARE_PATH,
            RestAwaitLifecycleProtocol.UNIT_SEAL_PATH, RestAwaitLifecycleProtocol.UNIT_SUSPENSION_PATH,
            RestAwaitLifecycleProtocol.UNIT_RESUME_PATH, RestTransitionWorkerProtocol.ASYNC_CALLBACK_PATH));
        paths.addAll(RestCommandEffectProtocol.ALL_PATHS);
        return Set.copyOf(paths);
    }

    @Inject
    @ConfigProperty(name = "pipeline.host.read-only", defaultValue = "false")
    boolean readOnlyHost;

    @Inject
    @ConfigProperty(name = "tpf.aws.durable.pinned-rest-worker", defaultValue = "false")
    boolean worker;

    @Inject
    @ConfigProperty(name = "tpf.aws.durable.rest-lifecycle-only", defaultValue = "false")
    boolean lifecycle;

    @PostConstruct
    void validateMode() {
        if (readOnlyHost && (worker || lifecycle)) {
            throw new IllegalStateException(
                "pipeline.host.read-only=true cannot be combined with "
                    + "tpf.aws.durable.pinned-rest-worker=true or tpf.aws.durable.rest-lifecycle-only=true");
        }
    }

    @Override
    public void filter(ContainerRequestContext request) {
        if (readOnlyHost) {
            if (worker || lifecycle) {
                request.abortWith(Response.status(Response.Status.NOT_FOUND).build());
            }
            return;
        }
        if (!worker && !lifecycle) {
            return;
        }
        String path = request.getUriInfo().getRequestUri().getRawPath();
        String method = request.getMethod();
        boolean workerRoute = "POST".equals(method) && WORKER_POSTS.contains(path)
            || "GET".equals(method) && RestTransitionWorkerProtocol.CAPABILITIES_PATH.equals(path);
        boolean lifecycleRoute = "POST".equals(method) && LIFECYCLE_POSTS.contains(path);
        if (!(worker && !lifecycle && workerRoute || lifecycle && !worker && lifecycleRoute)) {
            request.abortWith(Response.status(Response.Status.NOT_FOUND).build());
        }
    }
}
