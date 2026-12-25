package org.pipelineframework.aws.durable;

import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import org.junit.jupiter.api.Test;
import org.pipelineframework.awaitable.RestAwaitLifecycleProtocol;
import org.pipelineframework.command.RestCommandEffectProtocol;
import org.pipelineframework.orchestrator.RestTransitionWorkerProtocol;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class AwsDurableRestEndpointFilterTest {
    @Test
    void lifecycleAssemblyAcceptsOnlyTypedWorkerCallbacks() {
        var filter = new AwsDurableRestEndpointFilter();
        filter.lifecycle = true;

        var registration = request("POST", RestAwaitLifecycleProtocol.REGISTRATION_PATH);
        filter.filter(registration);
        verify(registration, never()).abortWith(any());

        for (String commandPath : RestCommandEffectProtocol.ALL_PATHS) {
            var post = request("POST", commandPath);
            filter.filter(post);
            verify(post, never()).abortWith(any());

            var get = request("GET", commandPath);
            filter.filter(get);
            verify(get).abortWith(argThat(response -> response.getStatus() == Response.Status.NOT_FOUND.getStatusCode()));
        }

        var admin = request("POST", "/tpf/admin/tenants/tenant/pipelines/pipeline/workers/register");
        filter.filter(admin);
        verify(admin).abortWith(argThat(response -> response.getStatus() == Response.Status.NOT_FOUND.getStatusCode()));

        var transition = request("POST", RestTransitionWorkerProtocol.EXECUTE_PATH);
        filter.filter(transition);
        verify(transition).abortWith(any());
    }

    @Test
    void workerAssemblyAcceptsProjectionAndRejectsCoordinatorCallbacks() {
        var filter = new AwsDurableRestEndpointFilter();
        filter.worker = true;

        var projection = request("POST", RestTransitionWorkerProtocol.AWAIT_VALUE_OPERATION_PATH);
        filter.filter(projection);
        verify(projection, never()).abortWith(any());

        var callback = request("POST", RestAwaitLifecycleProtocol.REPORT_PATH);
        filter.filter(callback);
        verify(callback).abortWith(any());

        for (String commandPath : RestCommandEffectProtocol.ALL_PATHS) {
            var blocked = request("POST", commandPath);
            filter.filter(blocked);
            verify(blocked).abortWith(argThat(response -> response.getStatus() == Response.Status.NOT_FOUND.getStatusCode()));
        }

        var queryPost = request("POST", "/app/queries/list-items");
        filter.filter(queryPost);
        verify(queryPost).abortWith(argThat(response -> response.getStatus() == Response.Status.NOT_FOUND.getStatusCode()));

        var queryGet = request("GET", "/app/queries/item-summary");
        filter.filter(queryGet);
        verify(queryGet).abortWith(argThat(response -> response.getStatus() == Response.Status.NOT_FOUND.getStatusCode()));
    }

    @Test
    void readOnlyHostAllowsQueryRoutesAndFailsClosedWhenCombinedWithDurableRoles() {
        var readOnly = new AwsDurableRestEndpointFilter();
        readOnly.readOnlyHost = true;
        assertDoesNotThrow(readOnly::validateMode);

        var queryPost = request("POST", "/app/queries/list-items");
        readOnly.filter(queryPost);
        verify(queryPost, never()).abortWith(any());

        var queryGet = request("GET", "/app/queries/item-summary");
        readOnly.filter(queryGet);
        verify(queryGet, never()).abortWith(any());

        var conflictingWorker = new AwsDurableRestEndpointFilter();
        conflictingWorker.readOnlyHost = true;
        conflictingWorker.worker = true;
        assertThrows(IllegalStateException.class, conflictingWorker::validateMode);
        var blockedWorkerQuery = request("GET", "/app/queries/item-summary");
        conflictingWorker.filter(blockedWorkerQuery);
        verify(blockedWorkerQuery).abortWith(argThat(response -> response.getStatus() == Response.Status.NOT_FOUND.getStatusCode()));

        var conflictingLifecycle = new AwsDurableRestEndpointFilter();
        conflictingLifecycle.readOnlyHost = true;
        conflictingLifecycle.lifecycle = true;
        assertThrows(IllegalStateException.class, conflictingLifecycle::validateMode);
        var blockedLifecycleQuery = request("POST", "/app/queries/list-items");
        conflictingLifecycle.filter(blockedLifecycleQuery);
        verify(blockedLifecycleQuery).abortWith(argThat(response -> response.getStatus() == Response.Status.NOT_FOUND.getStatusCode()));
    }

    private static ContainerRequestContext request(String method, String path) {
        var request = mock(ContainerRequestContext.class);
        var uri = mock(UriInfo.class);
        when(request.getMethod()).thenReturn(method);
        when(request.getUriInfo()).thenReturn(uri);
        when(uri.getRequestUri()).thenReturn(java.net.URI.create("https://localhost" + path));
        return request;
    }
}
