package io.quarkiverse.flow.providers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.jackson.JsonCloudEventData;
import io.serverlessworkflow.api.WorkflowFormat;
import io.serverlessworkflow.api.WorkflowReader;
import io.serverlessworkflow.impl.WorkflowApplication;
import io.serverlessworkflow.impl.WorkflowDefinition;
import io.serverlessworkflow.impl.WorkflowInstance;
import io.serverlessworkflow.impl.WorkflowStatus;

// TODO: remove together with AllStrategyCorrelationInfoCustomizer, DefinitionScopedAllStrategyCorrelationInfo
//  and DefinitionScopedAllStrategyCorrelationInfoTest once quarkus-flow moves to Serverless Workflow SDK 8.x,
//  which keeps one InMemoryAllStrategyCorrelationInfo per definition
//  (https://github.com/open-workflow-specification/sdk-java/pull/1872).
class DefinitionScopedAllStrategyCorrelationInfoTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final AtomicInteger IDS = new AtomicInteger();

    private WorkflowApplication application;

    @BeforeEach
    void init() {
        application = WorkflowApplication.builder()
                .withAllStrategyCorrelationInfoFactory(definition -> new DefinitionScopedAllStrategyCorrelationInfo())
                .build();
    }

    @AfterEach
    void close() {
        application.close();
    }

    @Test
    @DisplayName("two_all_scheduled_definitions_start_independently")
    void two_all_scheduled_definitions_start_independently() throws IOException {
        WorkflowDefinition placed = application.workflowDefinition(allOf("orders-placed", "com.example.shop.order.placed"));
        WorkflowDefinition shipped = application
                .workflowDefinition(allOf("orders-shipped", "com.example.shop.order.shipped"));

        publish("com.example.shop.order.placed", "keyboard");
        publish("com.example.shop.order.placed", "mouse");
        publish("com.example.shop.order.shipped", "keyboard");
        publish("com.example.shop.order.shipped", "mouse");

        await().atMost(Duration.ofSeconds(5))
                .until(() -> completed(placed.scheduledInstances()) == 1 && completed(shipped.scheduledInstances()) == 1);
        assertThat((Collection<Object>) placed.scheduledInstances().iterator().next().output().asJavaObject())
                .containsExactlyInAnyOrder("keyboard", "mouse");
        assertThat((Collection<Object>) shipped.scheduledInstances().iterator().next().output().asJavaObject())
                .containsExactlyInAnyOrder("keyboard", "mouse");
    }

    @Test
    @DisplayName("all_waits_for_every_filter_before_starting")
    void all_waits_for_every_filter_before_starting() throws IOException {
        WorkflowDefinition placed = application.workflowDefinition(allOf("orders-placed", "com.example.shop.order.placed"));

        publish("com.example.shop.order.placed", "keyboard");
        publish("com.example.shop.order.placed", "keyboard");

        await().pollDelay(Duration.ofMillis(300)).atMost(Duration.ofSeconds(1))
                .until(() -> placed.scheduledInstances().isEmpty());

        publish("com.example.shop.order.placed", "mouse");

        await().atMost(Duration.ofSeconds(5)).until(() -> completed(placed.scheduledInstances()) == 1);
    }

    private static long completed(Collection<WorkflowInstance> instances) {
        return instances.stream().filter(i -> i.status() == WorkflowStatus.COMPLETED).count();
    }

    private void publish(String type, String item) {
        var event = CloudEventBuilder.v1()
                .withId(Integer.toString(IDS.incrementAndGet()))
                .withType(type)
                .withSource(URI.create("https://shop.example"))
                .withData(JsonCloudEventData.wrap(MAPPER.valueToTree(Map.of("item", item))))
                .build();
        application.eventPublishers().forEach(publisher -> publisher.publish(event));
    }

    private static io.serverlessworkflow.api.types.Workflow allOf(String name, String type) throws IOException {
        return WorkflowReader.readWorkflowFromString("""
                document:
                  dsl: '1.0.0'
                  namespace: test
                  name: %s
                  version: '0.1.0'
                schedule:
                  on:
                    all:
                      - with:
                          type: %s
                          data: ${ .item == "keyboard" }
                      - with:
                          type: %s
                          data: ${ .item == "mouse" }
                do:
                  - collect:
                      set: ${ [$workflow.input[] | .data.item] }
                """.formatted(name, type, type), WorkflowFormat.YAML);
    }
}
