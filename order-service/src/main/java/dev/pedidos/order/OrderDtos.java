package dev.pedidos.order;

import java.util.List;
import java.util.UUID;

public final class OrderDtos {

    private OrderDtos() {}

    public record ItemRequest(String sku, int quantity, long unitPriceCents) {}

    public record CreateOrderRequest(String customerId, List<ItemRequest> items) {}

    public record OrderView(UUID id, String customerId, long totalCents, String status, String reason,
                            List<ItemRequest> items) {}
}
