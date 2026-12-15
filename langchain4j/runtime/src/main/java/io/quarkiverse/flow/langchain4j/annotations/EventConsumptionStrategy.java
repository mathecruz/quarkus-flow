package io.quarkiverse.flow.langchain4j.annotations;

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Mirrors the Serverless Workflow
 * <a href="https://github.com/serverlessworkflow/specification/blob/main/dsl-reference.md#event-consumption-strategy">event
 * consumption strategy</a> used by {@link ScheduleOn#on()}.
 * <p>
 * Exactly one of {@link #one()}, {@link #all()} or {@link #any()} must be set.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target({})
public @interface EventConsumptionStrategy {

    /**
     * Triggers when one event matching the filter is consumed. Must contain exactly one filter.
     */
    EventFilter[] one() default {};

    /**
     * Triggers once all the filters have matched an event.
     */
    EventFilter[] all() default {};

    /**
     * Triggers when any of the filters matches an event.
     */
    EventFilter[] any() default {};
}
