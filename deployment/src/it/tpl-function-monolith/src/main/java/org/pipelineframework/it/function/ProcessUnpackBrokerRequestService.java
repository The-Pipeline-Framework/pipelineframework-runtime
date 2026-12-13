package org.pipelineframework.it.function;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import org.pipelineframework.it.function.domain.BrokerRequest;
import org.pipelineframework.it.function.domain.ByodS3Invocation;
import org.pipelineframework.service.ReactiveService;

@ApplicationScoped
public class ProcessUnpackBrokerRequestService implements ReactiveService<BrokerRequest, ByodS3Invocation> {
    @Override
    public Uni<ByodS3Invocation> process(BrokerRequest request) {
        return Uni.createFrom().item(switch (request) {
            case BrokerRequest.PartnerRequest partner -> new ByodS3Invocation(
                partner.value().attributes(), partner.value().note().asOptional().orElse("omitted"));
            case BrokerRequest.App_config config -> new ByodS3Invocation(
                config.value().attributes(), config.value().section());
        });
    }
}
