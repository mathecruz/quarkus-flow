package io.quarkiverse.flow.langchain4j.workflow;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

import jakarta.inject.Inject;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.cloudevents.CloudEvent;
import io.quarkiverse.flow.Flow;
import io.quarkiverse.flow.dsl.FlowDSL;
import io.quarkiverse.flow.dsl.FlowWorkflowBuilder;
import io.quarkiverse.flow.dsl.FuncCallStep;
import io.quarkiverse.flow.langchain4j.schedule.ScheduleType;
import io.serverlessworkflow.api.WorkflowFormat;
import io.serverlessworkflow.api.types.ListenTo;
import io.serverlessworkflow.api.types.Schedule;
import io.serverlessworkflow.api.types.Workflow;

/**
 * A template method class to serve as skeleton for generating schedulable workflows with Gizmo.
 */
public abstract class AbstractSchedulableFlow extends Flow {

    static final Logger log = LoggerFactory.getLogger(AbstractSchedulableFlow.class);

    private static final CloudEvent[] NO_EVENTS = new CloudEvent[0];

    @Inject
    protected ObjectMapper jackson;

    public ObjectMapper objectMapper() {
        return jackson;
    }

    // the task's name is the same name as the planner agent method
    protected abstract String taskName();

    // events consumed by the schedule: one for the one/any strategies, one per filter for all, none for cron/every
    protected abstract <T> T consume(CloudEvent[] events);

    protected abstract String namespace();

    protected abstract String name();

    protected abstract String version();

    protected abstract ScheduleType scheduleType();

    // the cron expression, the ISO 8601 duration, or the schedule.on definition serialized as JSON
    protected abstract String value();

    /**
     * Returns the data of the consumed events as a single JSON node used to bind the agent method parameters.
     * <p>
     * A single event yields its data. Several events (the {@code all} strategy) yield their data objects merged in
     * filter declaration order; a top-level field present in more than one event fails the execution, since it is
     * not possible to decide which value to bind.
     */
    public JsonNode payload(CloudEvent[] events) {
        if (events.length == 1) {
            return data(events[0]);
        }
        ObjectNode merged = jackson.createObjectNode();
        Map<String, String> fieldOrigins = new HashMap<>();
        for (CloudEvent event : events) {
            JsonNode data = data(event);
            if (!data.isObject()) {
                throw new IllegalStateException("Cannot bind the events of schedulable workflow '" + name()
                        + "': the data of event '" + event.getId() + "' (type '" + event.getType()
                        + "') is not a JSON object, so it cannot be merged with the data of the other events.");
            }
            Iterator<Map.Entry<String, JsonNode>> fields = data.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> field = fields.next();
                String previousType = fieldOrigins.putIfAbsent(field.getKey(), event.getType());
                if (previousType != null) {
                    throw new IllegalStateException("Cannot bind the events of schedulable workflow '" + name()
                            + "': field '" + field.getKey() + "' is present in the data of events of type '"
                            + previousType + "' and '" + event.getType() + "'.");
                }
                merged.set(field.getKey(), field.getValue());
            }
        }
        return merged;
    }

    private JsonNode data(CloudEvent event) {
        if (event.getData() == null) {
            return NullNode.getInstance();
        }
        try {
            return jackson.readTree(event.getData().toBytes());
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read the data of event '" + event.getId() + "'", e);
        }
    }

    @Override
    public Workflow descriptor() {
        FlowWorkflowBuilder builder = FlowWorkflowBuilder.workflow(name(), namespace(), version());
        switch (scheduleType()) {
            case CRON -> builder.tasks(timerTask()).schedule(scheduleBuilder -> scheduleBuilder.cron(value()));
            case EVERY -> builder.tasks(timerTask()).schedule(scheduleBuilder -> scheduleBuilder.every(value()));
            case EVENT -> {
                Workflow workflow = builder
                        .tasks(FlowDSL.function(taskName(), events -> {
                            log.trace("Handling {} CloudEvent(s)", events.length);
                            return consume(events);
                        }, CloudEvent[].class))
                        .build();
                return workflow.withSchedule(new Schedule().withOn(listenTo()));
            }
        }
        return builder.build();
    }

    private FuncCallStep<CloudEvent, Object> timerTask() {
        // cron and every triggers carry no event
        return FlowDSL.function(taskName(), ignored -> consume(NO_EVENTS), CloudEvent.class);
    }

    private ListenTo listenTo() {
        try {
            return WorkflowFormat.JSON.mapper().readValue(value(), ListenTo.class);
        } catch (IOException e) {
            throw new UncheckedIOException("Invalid schedule.on definition for workflow '" + name() + "': " + value(), e);
        }
    }
}
