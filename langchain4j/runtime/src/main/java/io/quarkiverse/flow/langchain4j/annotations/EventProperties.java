package io.quarkiverse.flow.langchain4j.annotations;

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Mirrors the Serverless Workflow
 * <a href="https://github.com/serverlessworkflow/specification/blob/main/dsl-reference.md#event-properties">event
 * properties</a> used to filter events. Empty attributes are ignored.
 * <p>
 * Runtime expressions ({@code ${ ... }}) are evaluated against the attribute value ({@code .} is the attribute).
 * Workflow arguments such as {@code $workflow}, {@code $context} or {@code $secret} are not available, since no
 * workflow instance exists when the event is matched.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target({})
public @interface EventProperties {

    /**
     * The event id.
     */
    String id() default "";

    /**
     * The event source, as a literal URI or a runtime expression.
     */
    String source() default "";

    /**
     * The event type.
     */
    String type() default "";

    /**
     * The event time, as a literal ISO 8601 date-time or a runtime expression.
     */
    String time() default "";

    /**
     * The event subject.
     */
    String subject() default "";

    /**
     * The event data content type.
     */
    String datacontenttype() default "";

    /**
     * The event data schema, as a literal URI or a runtime expression.
     */
    String dataschema() default "";

    /**
     * A runtime expression evaluated against the event data. The event matches when it evaluates to {@code true}.
     */
    String data() default "";
}
