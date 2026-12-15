package io.quarkiverse.flow.langchain4j.annotations;

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Mirrors the Serverless Workflow
 * <a href="https://github.com/serverlessworkflow/specification/blob/main/dsl-reference.md#event-filter">event
 * filter</a>.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target({})
public @interface EventFilter {

    /**
     * The attributes the event must match.
     * <p>
     * A filter without {@link EventProperties#type()} is not supported yet: setting none fails the build until the
     * Serverless Workflow SDK applies the other attributes of a filter without type.
     */
    EventProperties with() default @EventProperties;
}
