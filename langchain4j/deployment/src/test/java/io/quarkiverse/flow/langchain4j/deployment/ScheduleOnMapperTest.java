package io.quarkiverse.flow.langchain4j.deployment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;

import org.jboss.jandex.ClassInfo;
import org.jboss.jandex.Index;
import org.jboss.jandex.MethodInfo;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import cloud.openworkflow.sdk.api.WorkflowFormat;
import cloud.openworkflow.sdk.api.types.ListenTo;
import io.quarkiverse.flow.langchain4j.annotations.EventConsumptionStrategy;
import io.quarkiverse.flow.langchain4j.annotations.EventFilter;
import io.quarkiverse.flow.langchain4j.annotations.EventProperties;
import io.quarkiverse.flow.langchain4j.annotations.ScheduleOn;
import io.quarkiverse.flow.langchain4j.schedule.Schedule;
import io.quarkiverse.flow.langchain4j.schedule.ScheduleType;

class ScheduleOnMapperTest {

    interface Triggers {

        @ScheduleOn(event = "com.example.shop.order.placed")
        void eventShorthand();

        @ScheduleOn(on = @EventConsumptionStrategy(one = @EventFilter(with = @EventProperties(type = "com.example.shop.order.placed"))))
        void one();

        @ScheduleOn(on = @EventConsumptionStrategy(all = {
                @EventFilter(with = @EventProperties(type = "com.example.shop.order.placed")),
                @EventFilter(with = @EventProperties(type = "com.example.shop.payment.confirmed"))
        }))
        void all();

        @ScheduleOn(on = @EventConsumptionStrategy(any = {
                @EventFilter(with = @EventProperties(type = "com.example.shop.order.placed")),
                @EventFilter(with = @EventProperties(type = "com.example.shop.order.cancelled"))
        }))
        void any();

        @ScheduleOn(on = @EventConsumptionStrategy(any = @EventFilter(with = @EventProperties(subject = "order-42"))))
        void filterWithoutType();

        @ScheduleOn(on = @EventConsumptionStrategy(one = @EventFilter(with = @EventProperties(type = "com.example.shop.order.placed", source = "https://shop.example/orders", subject = "order-42", data = "${ .total > 100 }"))))
        void literalSourceAndDataFilter();

        @ScheduleOn(on = @EventConsumptionStrategy(one = @EventFilter(with = @EventProperties(type = "com.example.shop.order.placed", source = "${ startswith(\"https://shop.example\") }"))))
        void expressionSource();

        @ScheduleOn(event = "com.example.shop.order.placed", on = @EventConsumptionStrategy(any = @EventFilter))
        void eventAndOn();

        @ScheduleOn(on = @EventConsumptionStrategy(one = @EventFilter, any = @EventFilter))
        void twoStrategies();

        @ScheduleOn(on = @EventConsumptionStrategy(one = { @EventFilter, @EventFilter }))
        void oneWithTwoFilters();

        @ScheduleOn(on = @EventConsumptionStrategy(one = @EventFilter(with = @EventProperties(type = "x", data = ".total > 100"))))
        void dataNotAnExpression();

        @ScheduleOn(on = @EventConsumptionStrategy(one = @EventFilter(with = @EventProperties(type = "x", time = "yesterday"))))
        void invalidTime();

        @ScheduleOn(on = @EventConsumptionStrategy(any = @EventFilter(with = @EventProperties(type = "x"))), every = "PT1M")
        void onAndEvery();
    }

    private static MethodInfo method(String name) throws IOException {
        ClassInfo triggers = Index.of(Triggers.class).getClassByName(Triggers.class);
        return triggers.firstMethod(name);
    }

    private static ListenTo listenTo(String methodName) throws IOException {
        MethodInfo method = method(methodName);
        String json = ScheduleOnMapper.toJson(method, method.annotation(ScheduleOn.class));
        return WorkflowFormat.JSON.mapper().readValue(json, ListenTo.class);
    }

    private static String error(String methodName) throws IOException {
        MethodInfo method = method(methodName);
        try {
            FlowLangChain4jProcessor.buildSchedule(method);
        } catch (IllegalStateException e) {
            return e.getMessage();
        }
        throw new AssertionError("Expected @ScheduleOn on " + methodName + " to be rejected");
    }

    @Test
    @DisplayName("event_shorthand_maps_to_one_with_type")
    void event_shorthand_maps_to_one_with_type() throws IOException {
        ListenTo listenTo = listenTo("eventShorthand");

        assertThat(listenTo.getOneEventConsumptionStrategy().getOne().getWith().getType())
                .isEqualTo("com.example.shop.order.placed");
    }

    @Test
    @DisplayName("event_shorthand_and_explicit_one_produce_the_same_definition")
    void event_shorthand_and_explicit_one_produce_the_same_definition() throws IOException {
        MethodInfo shorthand = method("eventShorthand");
        MethodInfo one = method("one");

        assertThat(ScheduleOnMapper.toJson(shorthand, shorthand.annotation(ScheduleOn.class)))
                .isEqualTo(ScheduleOnMapper.toJson(one, one.annotation(ScheduleOn.class)));
    }

    @Test
    @DisplayName("all_maps_every_filter_in_declaration_order")
    void all_maps_every_filter_in_declaration_order() throws IOException {
        ListenTo listenTo = listenTo("all");

        assertThat(listenTo.getAllEventConsumptionStrategy().getAll())
                .extracting(filter -> filter.getWith().getType())
                .containsExactly("com.example.shop.order.placed", "com.example.shop.payment.confirmed");
    }

    @Test
    @DisplayName("any_maps_every_filter")
    void any_maps_every_filter() throws IOException {
        ListenTo listenTo = listenTo("any");

        assertThat(listenTo.getAnyEventConsumptionStrategy().getAny())
                .extracting(filter -> filter.getWith().getType())
                .containsExactly("com.example.shop.order.placed", "com.example.shop.order.cancelled");
    }

    @Test
    @DisplayName("rejects_filter_without_type")
    void rejects_filter_without_type() throws IOException {
        assertThat(error("filterWithoutType")).contains("a @EventFilter without type is not supported yet");
    }

    @Test
    @DisplayName("event_properties_map_literal_source_data_expression_and_subject")
    void event_properties_map_literal_source_data_expression_and_subject() throws IOException {
        cloud.openworkflow.sdk.api.types.EventProperties with = listenTo("literalSourceAndDataFilter")
                .getOneEventConsumptionStrategy().getOne().getWith();

        assertThat(with.getSource().getUriTemplate().getLiteralUri()).hasToString("https://shop.example/orders");
        assertThat(with.getSource().getRuntimeExpression()).isNull();
        assertThat(with.getData().getRuntimeExpression()).isEqualTo("${ .total > 100 }");
        assertThat(with.getSubject()).isEqualTo("order-42");
    }

    @Test
    @DisplayName("source_expression_maps_to_a_runtime_expression")
    void source_expression_maps_to_a_runtime_expression() throws IOException {
        cloud.openworkflow.sdk.api.types.EventProperties with = listenTo("expressionSource")
                .getOneEventConsumptionStrategy().getOne().getWith();

        assertThat(with.getSource().getRuntimeExpression()).isEqualTo("${ startswith(\"https://shop.example\") }");
        assertThat(with.getSource().getUriTemplate()).isNull();
    }

    @Test
    @DisplayName("build_schedule_creates_an_event_schedule_holding_the_json")
    void build_schedule_creates_an_event_schedule_holding_the_json() throws IOException {
        MethodInfo method = method("all");

        Schedule schedule = FlowLangChain4jProcessor.buildSchedule(method);

        assertThat(schedule.scheduleType()).isEqualTo(ScheduleType.EVENT);
        assertThat(schedule.value()).isEqualTo(ScheduleOnMapper.toJson(method, method.annotation(ScheduleOn.class)));
    }

    @Test
    @DisplayName("rejects_event_and_on_together")
    void rejects_event_and_on_together() throws IOException {
        assertThat(error("eventAndOn")).contains("Triggers#eventAndOn").contains("event and on cannot be set together");
    }

    @Test
    @DisplayName("rejects_more_than_one_strategy")
    void rejects_more_than_one_strategy() throws IOException {
        assertThat(error("twoStrategies")).contains("exactly one of one, all or any");
    }

    @Test
    @DisplayName("rejects_one_with_several_filters")
    void rejects_one_with_several_filters() throws IOException {
        assertThat(error("oneWithTwoFilters")).contains("one accepts exactly one @EventFilter");
    }

    @Test
    @DisplayName("rejects_data_that_is_not_an_expression")
    void rejects_data_that_is_not_an_expression() throws IOException {
        assertThat(error("dataNotAnExpression")).contains("data must be a runtime expression");
    }

    @Test
    @DisplayName("rejects_invalid_literal_time")
    void rejects_invalid_literal_time() throws IOException {
        assertThat(error("invalidTime")).contains("not a valid schedule.on");
    }

    @Test
    @DisplayName("rejects_on_together_with_every")
    void rejects_on_together_with_every() {
        assertThatThrownBy(() -> FlowLangChain4jProcessor.buildSchedule(method("onAndEvery")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Exactly one schedule strategy");
    }
}
