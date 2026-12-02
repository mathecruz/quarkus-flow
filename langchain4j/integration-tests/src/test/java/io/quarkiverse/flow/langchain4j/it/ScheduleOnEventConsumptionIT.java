package io.quarkiverse.flow.langchain4j.it;

import static io.quarkiverse.flow.langchain4j.it.WiremockOllamaUtils.startOllamaMock;
import static io.quarkiverse.flow.langchain4j.it.WiremockOllamaUtils.stubShopAcknowledger;
import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import jakarta.inject.Inject;
import jakarta.persistence.EntityManager;
import jakarta.transaction.Transactional;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;

import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.jackson.JsonCloudEventData;
import io.quarkiverse.flow.langchain4j.it.schedulable.ShopTriggersAgentic;
import io.quarkiverse.flow.langchain4j.it.schedulable.ShopTriggersAgentic.Invoice;
import io.quarkiverse.flow.langchain4j.it.schedulable.ShopTriggersAgentic.Order;
import io.quarkiverse.flow.langchain4j.it.schedulable.ShopTriggersAgentic.Review;
import io.quarkiverse.flow.langchain4j.it.schedulable.ShopTriggersAgentic.Sale;
import io.quarkiverse.flow.langchain4j.it.schedulable.ShopTriggersAgentic.Shipment;
import io.quarkiverse.flow.langchain4j.it.schedulable.ShopTriggersAgentic.Stock;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import io.quarkus.test.junit.QuarkusTest;
import io.serverlessworkflow.impl.WorkflowApplication;

@QuarkusTest
@QuarkusTestResource(value = ScheduleOnEventConsumptionIT.OllamaMockResource.class, restrictToAnnotatedClass = true)
public class ScheduleOnEventConsumptionIT {

    private static final URI SHOP = URI.create("https://shop.example/orders");

    public static class OllamaMockResource implements QuarkusTestResourceLifecycleManager {

        private WireMockServer wireMock;

        @Override
        public Map<String, String> start() {
            wireMock = startOllamaMock();
            stubShopAcknowledger(wireMock);
            return Map.of("quarkus.langchain4j.ollama.base-url", wireMock.baseUrl());
        }

        @Override
        public void stop() {
            if (wireMock != null) {
                wireMock.stop();
            }
        }
    }

    @Inject
    WorkflowApplication workflowApp;

    @Inject
    ObjectMapper objectMapper;

    @Inject
    EntityManager em;

    @BeforeEach
    void clearReceived() {
        ShopTriggersAgentic.RECEIVED.clear();
    }

    @AfterEach
    @Transactional
    void cleanupDatabase() {
        em.createNativeQuery("DELETE FROM task_info_entity").executeUpdate();
        em.createNativeQuery("DELETE FROM cloud_event_entity").executeUpdate();
        em.createNativeQuery("DELETE FROM workflow_instance_entity").executeUpdate();
    }

    @Test
    @DisplayName("one_with_data_filter_triggers_only_for_matching_events")
    void one_with_data_filter_triggers_only_for_matching_events() {
        publish("com.example.shop.order.placed", SHOP, Map.of("orderId", "small", "total", 50));
        publish("com.example.shop.order.placed", SHOP, Map.of("orderId", "big", "total", 150));

        awaitReceived("big-order", new Order("big", 150));
        assertNoOtherInputs("big-order", new Order("big", 150));
    }

    @Test
    @DisplayName("any_triggers_for_each_declared_event_type")
    void any_triggers_for_each_declared_event_type() {
        publish("com.example.shop.order.cancelled", SHOP, Map.of("orderId", "o-1"));
        publish("com.example.shop.order.refunded", SHOP, Map.of("orderId", "o-2"));

        awaitReceived("closed-order", new Order("o-1", null), new Order("o-2", null));
    }

    @Test
    @DisplayName("all_triggers_once_every_filter_matched_and_merges_the_event_data")
    void all_triggers_once_every_filter_matched_and_merges_the_event_data() {
        publish("com.example.shop.payment.confirmed", SHOP, Map.of("orderId", "o-3", "amount", 99));
        assertNoOtherInputs("shipment");

        publish("com.example.shop.parcel.packed", SHOP, Map.of("warehouse", "lisbon"));

        awaitReceived("shipment", new Shipment("o-3", "lisbon"));
    }

    @Test
    @DisplayName("two_all_triggers_in_the_same_application_do_not_interfere")
    void two_all_triggers_in_the_same_application_do_not_interfere() {
        publish("com.example.shop.payment.confirmed", SHOP, Map.of("orderId", "o-4"));
        publish("com.example.shop.invoice.issued", SHOP, Map.of("invoiceId", "i-1"));
        publish("com.example.shop.parcel.packed", SHOP, Map.of("warehouse", "porto"));
        publish("com.example.shop.invoice.sent", SHOP, Map.of("email", "buyer@example.com"));

        awaitReceived("shipment", new Shipment("o-4", "porto"));
        awaitReceived("invoice", new Invoice("i-1", "buyer@example.com"));
    }

    @Test
    @DisplayName("literal_source_filter_triggers_only_for_that_source")
    void literal_source_filter_triggers_only_for_that_source() {
        publish("com.example.shop.review.posted", URI.create("https://shop.example/other"), Map.of("reviewId", "r-1"));
        publish("com.example.shop.review.posted", URI.create("https://shop.example/reviews"), Map.of("reviewId", "r-2"));

        awaitReceived("review", new Review("r-2"));
        assertNoOtherInputs("review", new Review("r-2"));
    }

    @Test
    @DisplayName("expression_source_filter_triggers_only_for_matching_sources")
    void expression_source_filter_triggers_only_for_matching_sources() {
        publish("com.example.shop.sale.completed", URI.create("https://shop.example/sales"), Map.of("saleId", "s-1"));
        publish("com.example.shop.sale.completed", URI.create("https://partner.example/sales"), Map.of("saleId", "s-2"));

        awaitReceived("partner-sale", new Sale("s-2"));
        assertNoOtherInputs("partner-sale", new Sale("s-2"));
    }

    @Test
    @DisplayName("subject_filter_triggers_only_for_matching_events")
    void subject_filter_triggers_only_for_matching_events() {
        publish(builder("com.example.shop.stock.low", SHOP, Map.of("sku", "sku-2")).withSubject("sku-2"));
        publish(builder("com.example.shop.stock.low", SHOP, Map.of("sku", "sku-1")).withSubject("sku-1"));

        awaitReceived("low-stock", new Stock("sku-1"));
        assertNoOtherInputs("low-stock", new Stock("sku-1"));
    }

    private void awaitReceived(String trigger, Object... inputs) {
        Awaitility.await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(inputs(trigger)).containsExactlyInAnyOrder(inputs));
    }

    // gives non-matching events some time to (wrongly) trigger the workflow before asserting
    private void assertNoOtherInputs(String trigger, Object... inputs) {
        Awaitility.await().pollDelay(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(inputs(trigger)).containsExactlyInAnyOrder(inputs));
    }

    private static List<Object> inputs(String trigger) {
        return ShopTriggersAgentic.RECEIVED.stream()
                .filter(received -> received.trigger().equals(trigger))
                .map(ShopTriggersAgentic.Received::input)
                .toList();
    }

    private void publish(String type, URI source, Map<String, Object> data) {
        publish(builder(type, source, data));
    }

    private void publish(CloudEventBuilder builder) {
        workflowApp.eventPublishers().iterator().next().publish(builder.build());
    }

    private CloudEventBuilder builder(String type, URI source, Map<String, Object> data) {
        return CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(source)
                .withType(type)
                .withData(JsonCloudEventData.wrap(objectMapper.valueToTree(data)));
    }
}
