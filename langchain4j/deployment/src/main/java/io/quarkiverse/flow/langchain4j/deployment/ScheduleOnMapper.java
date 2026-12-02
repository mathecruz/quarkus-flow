package io.quarkiverse.flow.langchain4j.deployment;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.jboss.jandex.AnnotationInstance;
import org.jboss.jandex.AnnotationValue;
import org.jboss.jandex.MethodInfo;

import com.fasterxml.jackson.core.JsonProcessingException;

import io.serverlessworkflow.api.WorkflowFormat;
import io.serverlessworkflow.api.types.ListenTo;

/**
 * Maps the event members of {@link io.quarkiverse.flow.langchain4j.annotations.ScheduleOn} ({@code event} and
 * {@code on}) to the Serverless Workflow {@code schedule.on} definition, serialized as JSON.
 */
final class ScheduleOnMapper {

    private static final String[] EVENT_PROPERTIES = { "id", "source", "type", "time", "subject", "datacontenttype",
            "dataschema", "data" };

    private final MethodInfo method;

    private ScheduleOnMapper(MethodInfo method) {
        this.method = method;
    }

    /**
     * Returns the {@code schedule.on} JSON for the given {@code @ScheduleOn}, or {@code null} when neither
     * {@code event} nor {@code on} is set.
     *
     * @throws IllegalStateException when the annotation is invalid
     */
    static String toJson(MethodInfo method, AnnotationInstance scheduleOn) {
        return new ScheduleOnMapper(method).map(scheduleOn);
    }

    private String map(AnnotationInstance scheduleOn) {
        String event = stringValue(scheduleOn, "event");
        AnnotationValue on = scheduleOn.value("on");
        boolean onSet = on != null && isSet(on.asNested());

        if (event != null && onSet) {
            throw invalid("event and on cannot be set together; use on = @EventConsumptionStrategy(...) only");
        }
        Map<String, Object> listenTo;
        if (event != null) {
            listenTo = Map.of("one", Map.of("with", Map.of("type", event)));
        } else if (onSet) {
            listenTo = strategy(on.asNested());
        } else {
            return null;
        }
        return validate(serialize(listenTo));
    }

    private Map<String, Object> strategy(AnnotationInstance strategy) {
        AnnotationInstance[] one = filters(strategy, "one");
        AnnotationInstance[] all = filters(strategy, "all");
        AnnotationInstance[] any = filters(strategy, "any");

        int configured = (one.length > 0 ? 1 : 0) + (all.length > 0 ? 1 : 0) + (any.length > 0 ? 1 : 0);
        if (configured != 1) {
            throw invalid("exactly one of one, all or any must be set in @EventConsumptionStrategy, but found "
                    + configured);
        }
        if (one.length > 1) {
            throw invalid("one accepts exactly one @EventFilter, but found " + one.length
                    + "; use all or any to declare several filters");
        }

        Map<String, Object> result = new LinkedHashMap<>();
        if (one.length == 1) {
            result.put("one", filter(one[0]));
        } else if (all.length > 0) {
            result.put("all", filterList(all));
        } else {
            result.put("any", filterList(any));
        }
        return result;
    }

    private List<Map<String, Object>> filterList(AnnotationInstance[] filters) {
        List<Map<String, Object>> result = new ArrayList<>(filters.length);
        for (AnnotationInstance filter : filters) {
            result.add(filter(filter));
        }
        return result;
    }

    private Map<String, Object> filter(AnnotationInstance filter) {
        AnnotationValue with = filter.value("with");
        return Map.of("with", properties(with == null ? null : with.asNested()));
    }

    private Map<String, Object> properties(AnnotationInstance with) {
        Map<String, Object> properties = new LinkedHashMap<>();
        for (String name : EVENT_PROPERTIES) {
            String value = with == null ? null : stringValue(with, name);
            if (value != null) {
                properties.put(name, value);
            }
        }
        // The spec does not require type, but the SDK registers a filter without type as a listener to every event,
        // ignoring its other attributes, keeping a single such listener per application, and matching the lifecycle
        // events of the instances it starts (endless loop)
        if (!properties.containsKey("type")) {
            throw invalid("a @EventFilter without type is not supported yet: the Serverless Workflow SDK ignores the "
                    + "other attributes of such a filter and matches every event. Declare "
                    + "with = @EventProperties(type = \"...\")");
        }
        String data = (String) properties.get("data");
        if (data != null && !isExpression(data)) {
            throw invalid("data must be a runtime expression such as ${ .total > 100 }, but was: " + data);
        }
        return properties;
    }

    private String serialize(Map<String, Object> listenTo) {
        try {
            return WorkflowFormat.JSON.mapper().writeValueAsString(listenTo);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize the schedule.on definition of " + coordinates(), e);
        }
    }

    // parse it back with the SDK model, so invalid literals (URIs, dates) fail the build instead of the startup
    private String validate(String json) {
        try {
            WorkflowFormat.JSON.mapper().readValue(json, ListenTo.class);
            return json;
        } catch (IOException e) {
            throw invalid("the event definition is not a valid schedule.on: "
                    + (e instanceof JsonProcessingException jpe ? jpe.getOriginalMessage() : e.getMessage()));
        }
    }

    private boolean isSet(AnnotationInstance strategy) {
        return filters(strategy, "one").length > 0 || filters(strategy, "all").length > 0
                || filters(strategy, "any").length > 0;
    }

    private static AnnotationInstance[] filters(AnnotationInstance strategy, String name) {
        AnnotationValue value = strategy.value(name);
        return value == null ? new AnnotationInstance[0] : value.asNestedArray();
    }

    private static String stringValue(AnnotationInstance annotation, String name) {
        AnnotationValue value = annotation.value(name);
        return value == null || value.asString().isBlank() ? null : value.asString();
    }

    private static boolean isExpression(String value) {
        String trimmed = value.trim();
        return trimmed.startsWith("${") && trimmed.endsWith("}");
    }

    private IllegalStateException invalid(String reason) {
        return new IllegalStateException("Invalid @ScheduleOn on " + coordinates() + ": " + reason);
    }

    private String coordinates() {
        return method.declaringClass().name() + "#" + method.name();
    }
}
