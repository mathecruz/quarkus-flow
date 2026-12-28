package io.quarkiverse.flow.langchain4j.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.quarkiverse.flow.langchain4j.schedule.ScheduleType;
import tools.jackson.databind.ObjectMapper;

class AbstractSchedulableFlowTest {

    private static final String PAYMENT = "com.example.shop.payment.confirmed";
    private static final String PARCEL = "com.example.shop.parcel.packed";

    private final ObjectMapper mapper = new ObjectMapper();
    private final AbstractSchedulableFlow flow = new ShipmentFlow();

    @BeforeEach
    void setUp() {
        flow.jackson = mapper;
    }

    @Test
    @DisplayName("several_events_are_merged_the_same_way_in_any_order")
    void several_events_are_merged_the_same_way_in_any_order() {
        CloudEvent payment = event(PAYMENT, "{\"orderId\":\"o-1\"}");
        CloudEvent parcel = event(PARCEL, "{\"warehouse\":\"lisbon\"}");

        var expected = mapper.readTree("{\"orderId\":\"o-1\",\"warehouse\":\"lisbon\"}");
        assertThat(flow.payload(new CloudEvent[] { payment, parcel })).isEqualTo(expected);
        assertThat(flow.payload(new CloudEvent[] { parcel, payment })).isEqualTo(expected);
    }

    @Test
    @DisplayName("same_top_level_field_in_two_events_fails")
    void same_top_level_field_in_two_events_fails() {
        CloudEvent payment = event(PAYMENT, "{\"orderId\":\"o-1\"}");
        CloudEvent parcel = event(PARCEL, "{\"orderId\":\"o-1\"}");

        assertThatThrownBy(() -> flow.payload(new CloudEvent[] { payment, parcel }))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("field 'orderId' is present in the data of events of type '%s' and '%s'",
                        PAYMENT, PARCEL);
    }

    @ParameterizedTest
    @ValueSource(strings = { "\"text\"", "[1,2]", "null" })
    @DisplayName("data_that_is_not_a_json_object_cannot_be_merged")
    void data_that_is_not_a_json_object_cannot_be_merged(String data) {
        CloudEvent payment = event(PAYMENT, "{\"orderId\":\"o-1\"}");
        CloudEvent parcel = event(PARCEL, data);

        assertThatThrownBy(() -> flow.payload(new CloudEvent[] { payment, parcel }))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(PARCEL)
                .hasMessageContaining(
                        "is not a JSON object, so it cannot be merged with the data of the other events");
    }

    private static CloudEvent event(String type, String data) {
        return CloudEventBuilder.v1()
                .withId(type + "-1")
                .withSource(URI.create("https://shop.example"))
                .withType(type)
                .withData("application/json", data.getBytes(StandardCharsets.UTF_8))
                .build();
    }

    private static class ShipmentFlow extends AbstractSchedulableFlow {

        @Override
        protected String taskName() {
            return "ship";
        }

        @Override
        protected <T> T consume(CloudEvent[] events) {
            return null;
        }

        @Override
        protected String namespace() {
            return "test";
        }

        @Override
        protected String name() {
            return "shipment";
        }

        @Override
        protected String version() {
            return "1.0.0";
        }

        @Override
        protected ScheduleType scheduleType() {
            return ScheduleType.EVENT;
        }

        @Override
        protected String value() {
            return "{}";
        }
    }
}
