package org.pipelineframework.extension;

import io.quarkus.arc.deployment.ValidationPhaseBuildItem;
import io.quarkus.arc.processor.BeanInfo;
import io.quarkus.arc.processor.BuildExtension;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.GeneratedResourceBuildItem;
import jakarta.enterprise.inject.AmbiguousResolutionException;
import jakarta.enterprise.inject.Default;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import org.jboss.jandex.AnnotationInstance;
import org.jboss.jandex.ClassType;
import org.pipelineframework.command.CommandEffectStore;
import org.pipelineframework.command.InMemoryCommandEffectStore;
import org.pipelineframework.orchestrator.release.PipelineReleaseRuntimeCapabilities;
import org.pipelineframework.query.QueryCaptureStore;

/** Seals actual retained CDI selection after build conditions and unused-bean removal. */
public class CommandStoreCapabilityBuildStep {
    /** Writes package facts from the stores eligible for unqualified runtime lookup. */
    @BuildStep
    GeneratedResourceBuildItem selectedStores(
        ValidationPhaseBuildItem validation,
        List<DurableStoreCapabilityBuildItem> durableProviders
    ) {
        var commands = selectedBeans(validation, CommandEffectStore.class);
        var queries = selectedBeans(validation, QueryCaptureStore.class);
        return new GeneratedResourceBuildItem(
            PipelineReleaseRuntimeCapabilities.RESOURCE_PATH,
            facts(commands, queries, durableProviders).encode());
    }

    /** Mirrors the default-qualified Instance lookup used by Command and Query execution. */
    private static List<String> selectedBeans(ValidationPhaseBuildItem validation, Class<?> store) {
        var resolver = validation.getContext().get(BuildExtension.Key.DEPLOYMENT).getBeanResolver();
        var candidates = resolver.resolveBeans(ClassType.create(store),
            Set.of(AnnotationInstance.builder(Default.class).build()));
        if (candidates.isEmpty()) return List.of();
        try {
            return List.of(selectedType(resolver.resolveAmbiguity(candidates)));
        } catch (AmbiguousResolutionException ambiguous) {
            // Runtime rejects multiple eligible stores; never advertise their capability as recoverable.
            return candidates.stream().map(CommandStoreCapabilityBuildStep::selectedType).sorted().toList();
        }
    }

    /** Producer return/field types are evidence; the producer's declaring class is not. */
    static String selectedType(BeanInfo bean) {
        return (bean.isProducer() ? bean.getProviderType().name() : bean.getBeanClass()).toString();
    }

    /** Recognises only exact supported implementations, failing closed when no durable provider is registered. */
    static PipelineReleaseRuntimeCapabilities facts(List<String> commands, List<String> queries) {
        return facts(commands, queries, List.of());
    }

    /** Recognises only exact supported durable implementations contributed by runtime extensions, failing closed otherwise. */
    static PipelineReleaseRuntimeCapabilities facts(
        List<String> commands,
        List<String> queries,
        List<DurableStoreCapabilityBuildItem> durableProviders
    ) {
        var facts = new HashMap<String, PipelineReleaseRuntimeCapabilities.Selection>();
        var providers = durableProviders == null ? List.<DurableStoreCapabilityBuildItem>of() : durableProviders;
        var matchedCommand = providers.stream()
            .filter(item -> item.kind() == DurableStoreCapabilityBuildItem.Kind.COMMAND_EFFECT)
            .filter(item -> commands.equals(List.of(item.implementationClassName())))
            .findFirst();
        if (matchedCommand.isPresent()) {
            var item = matchedCommand.orElseThrow();
            facts.put(item.capabilityId(),
                new PipelineReleaseRuntimeCapabilities.Selection(item.provider(), commands, true));
        } else {
            boolean memoryCommands = commands.equals(List.of(InMemoryCommandEffectStore.class.getName()));
            String commandProvider = memoryCommands ? "memory" : "unsupported";
            facts.put(PipelineReleaseRuntimeCapabilities.COMMAND_EFFECT_DYNAMODB,
                new PipelineReleaseRuntimeCapabilities.Selection(commandProvider, commands, false));
        }
        for (var item : providers) {
            if (item.kind() == DurableStoreCapabilityBuildItem.Kind.QUERY_CAPTURE
                && queries.equals(List.of(item.implementationClassName()))) {
                facts.put(item.capabilityId(),
                    new PipelineReleaseRuntimeCapabilities.Selection(item.provider(), queries, true));
            }
        }
        return new PipelineReleaseRuntimeCapabilities(1, facts);
    }
}
