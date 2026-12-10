package org.pipelineframework.it.function;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import org.pipelineframework.it.function.domain.ByodS3Invocation;
import org.pipelineframework.it.function.domain.ParsedRequest;
import org.pipelineframework.service.ReactiveService;

@ApplicationScoped
public class ProcessParseByodS3InvocationService implements ReactiveService<ByodS3Invocation, ParsedRequest> {
    @Override
    public Uni<ParsedRequest> process(ByodS3Invocation request) {
        return Uni.createFrom().item(new ParsedRequest(request.attributes(), request.summary()));
    }
}
