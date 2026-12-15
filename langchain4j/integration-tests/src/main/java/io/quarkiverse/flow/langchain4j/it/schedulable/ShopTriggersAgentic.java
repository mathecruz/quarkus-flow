package io.quarkiverse.flow.langchain4j.it.schedulable;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import dev.langchain4j.agentic.Agent;
import dev.langchain4j.agentic.declarative.Output;
import dev.langchain4j.agentic.declarative.SequenceAgent;
import dev.langchain4j.service.SystemMessage;
import dev.langchain4j.service.UserMessage;
import dev.langchain4j.service.V;
import io.quarkiverse.flow.langchain4j.annotations.EventConsumptionStrategy;
import io.quarkiverse.flow.langchain4j.annotations.EventFilter;
import io.quarkiverse.flow.langchain4j.annotations.EventProperties;
import io.quarkiverse.flow.langchain4j.annotations.ScheduleOn;

/**
 * Agentic workflows triggered by {@code @ScheduleOn(on = ...)}, one per event consumption scenario. Each one records
 * the input it was triggered with in {@link #RECEIVED}.
 */
public final class ShopTriggersAgentic {

    public static final List<Received> RECEIVED = new CopyOnWriteArrayList<>();

    private ShopTriggersAgentic() {
    }

    public record Received(String trigger, Object input) {
    }

    public record Order(String orderId, Integer total) {
    }

    public record Review(String reviewId) {
    }

    public record Sale(String saleId) {
    }

    public record Stock(String sku) {
    }

    public record Shipment(String orderId, String warehouse) {
    }

    public record Invoice(String invoiceId, String email) {
    }

    public interface ShopAcknowledger {

        @SystemMessage("You acknowledge shop events for the store team.")
        @UserMessage("Acknowledge the shop event.")
        @Agent(value = "Shop acknowledger", outputKey = "ack")
        String acknowledge();
    }

    public interface BigOrderTrigger {

        @Output
        static String done(@V("order") Order order, @V("ack") String ack) {
            RECEIVED.add(new Received("big-order", order));
            return ack;
        }

        @ScheduleOn(on = @EventConsumptionStrategy(one = @EventFilter(with = @EventProperties(type = "com.example.shop.order.placed", data = "${ .total > 100 }"))))
        @SequenceAgent(subAgents = { ShopAcknowledger.class })
        String bigOrder(@V("order") Order order);
    }

    public interface ClosedOrderTrigger {

        @Output
        static String done(@V("order") Order order, @V("ack") String ack) {
            RECEIVED.add(new Received("closed-order", order));
            return ack;
        }

        @ScheduleOn(on = @EventConsumptionStrategy(any = {
                @EventFilter(with = @EventProperties(type = "com.example.shop.order.cancelled")),
                @EventFilter(with = @EventProperties(type = "com.example.shop.order.refunded"))
        }))
        @SequenceAgent(subAgents = { ShopAcknowledger.class })
        String closedOrder(@V("order") Order order);
    }

    public interface ShipmentTrigger {

        @Output
        static String done(@V("orderId") String orderId, @V("warehouse") String warehouse, @V("ack") String ack) {
            RECEIVED.add(new Received("shipment", new Shipment(orderId, warehouse)));
            return ack;
        }

        @ScheduleOn(on = @EventConsumptionStrategy(all = {
                @EventFilter(with = @EventProperties(type = "com.example.shop.payment.confirmed")),
                @EventFilter(with = @EventProperties(type = "com.example.shop.parcel.packed"))
        }))
        @SequenceAgent(subAgents = { ShopAcknowledger.class })
        String ship(@V("orderId") String orderId, @V("warehouse") String warehouse);
    }

    public interface InvoiceTrigger {

        @Output
        static String done(@V("invoiceId") String invoiceId, @V("email") String email, @V("ack") String ack) {
            RECEIVED.add(new Received("invoice", new Invoice(invoiceId, email)));
            return ack;
        }

        @ScheduleOn(on = @EventConsumptionStrategy(all = {
                @EventFilter(with = @EventProperties(type = "com.example.shop.invoice.issued")),
                @EventFilter(with = @EventProperties(type = "com.example.shop.invoice.sent"))
        }))
        @SequenceAgent(subAgents = { ShopAcknowledger.class })
        String invoice(@V("invoiceId") String invoiceId, @V("email") String email);
    }

    public interface ReviewTrigger {

        @Output
        static String done(@V("review") Review review, @V("ack") String ack) {
            RECEIVED.add(new Received("review", review));
            return ack;
        }

        @ScheduleOn(on = @EventConsumptionStrategy(one = @EventFilter(with = @EventProperties(type = "com.example.shop.review.posted", source = "https://shop.example/reviews"))))
        @SequenceAgent(subAgents = { ShopAcknowledger.class })
        String review(@V("review") Review review);
    }

    public interface PartnerSaleTrigger {

        @Output
        static String done(@V("sale") Sale sale, @V("ack") String ack) {
            RECEIVED.add(new Received("partner-sale", sale));
            return ack;
        }

        @ScheduleOn(on = @EventConsumptionStrategy(one = @EventFilter(with = @EventProperties(type = "com.example.shop.sale.completed", source = "${ startswith(\"https://partner.\") }"))))
        @SequenceAgent(subAgents = { ShopAcknowledger.class })
        String partnerSale(@V("sale") Sale sale);
    }

    public interface LowStockTrigger {

        @Output
        static String done(@V("stock") Stock stock, @V("ack") String ack) {
            RECEIVED.add(new Received("low-stock", stock));
            return ack;
        }

        @ScheduleOn(on = @EventConsumptionStrategy(one = @EventFilter(with = @EventProperties(type = "com.example.shop.stock.low", subject = "sku-1"))))
        @SequenceAgent(subAgents = { ShopAcknowledger.class })
        String lowStock(@V("stock") Stock stock);
    }
}
