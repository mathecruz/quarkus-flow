package io.quarkiverse.flow.providers;

import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.function.Consumer;

import io.cloudevents.CloudEvent;
import io.serverlessworkflow.impl.events.EventRegistrationBuilder;
import io.serverlessworkflow.impl.scheduler.AllStrategyCorrelationInfo;

// TODO: remove together with AllStrategyCorrelationInfoCustomizer, DefinitionScopedAllStrategyCorrelationInfo
//  and DefinitionScopedAllStrategyCorrelationInfoTest once quarkus-flow moves to Serverless Workflow SDK 8.x,
//  which keeps one InMemoryAllStrategyCorrelationInfo per definition
//  (https://github.com/open-workflow-specification/sdk-java/pull/1872).
/**
 * In-memory {@link AllStrategyCorrelationInfo} holding the pending events of a single workflow definition.
 * <p>
 * The SDK default ({@code InMemoryAllStrategyCorrelationInfo.instance()}) is a JVM-wide singleton whose
 * {@code init} overwrites the previous state, so two definitions scheduled with {@code schedule.on.all} in the
 * same application interfere with each other. One instance of this class is created per definition instead.
 */
public class DefinitionScopedAllStrategyCorrelationInfo implements AllStrategyCorrelationInfo {

    private final Map<EventRegistrationBuilder, Collection<CloudEvent>> correlatedEvents = new HashMap<>();
    private Consumer<Map<EventRegistrationBuilder, CloudEvent>> starter;

    @Override
    public void init(Collection<EventRegistrationBuilder> regs, Consumer<Map<EventRegistrationBuilder, CloudEvent>> starter) {
        synchronized (correlatedEvents) {
            this.starter = starter;
            correlatedEvents.clear();
            regs.forEach(reg -> correlatedEvents.put(reg, new LinkedHashSet<>()));
        }
    }

    @Override
    public void correlate(EventRegistrationBuilder reg, CloudEvent event) {
        Map<EventRegistrationBuilder, CloudEvent> result = new HashMap<>();
        synchronized (correlatedEvents) {
            Collection<CloudEvent> pending = correlatedEvents.get(reg);
            if (pending == null) {
                return;
            }
            pending.add(event);
            if (correlatedEvents.values().stream().noneMatch(Collection::isEmpty)) {
                for (Map.Entry<EventRegistrationBuilder, Collection<CloudEvent>> entry : correlatedEvents.entrySet()) {
                    Iterator<CloudEvent> iter = entry.getValue().iterator();
                    result.put(entry.getKey(), iter.next());
                    iter.remove();
                }
            }
        }
        if (!result.isEmpty()) {
            starter.accept(result);
        }
    }

    @Override
    public void close() {
        synchronized (correlatedEvents) {
            correlatedEvents.clear();
        }
    }
}
