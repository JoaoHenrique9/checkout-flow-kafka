package dev.pedidos.inventory;

import dev.pedidos.events.OrderCreated;
import dev.pedidos.events.PaymentFailed;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class InventoryListeners {

    private final InventoryService inventory;

    public InventoryListeners(InventoryService inventory) {
        this.inventory = inventory;
    }

    @KafkaListener(topics = "order.created")
    void onOrderCreated(OrderCreated event) {
        inventory.reserve(event);
    }

    @KafkaListener(topics = "payment.failed")
    void onPaymentFailed(PaymentFailed event) {
        inventory.release(event.getOrderId());
    }
}
