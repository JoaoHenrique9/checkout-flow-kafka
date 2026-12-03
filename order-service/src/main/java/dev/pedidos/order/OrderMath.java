package dev.pedidos.order;

import dev.pedidos.order.OrderDtos.ItemRequest;
import java.util.List;

final class OrderMath {

    private OrderMath() {}

    /** Valor em centavos (long) para nunca usar ponto flutuante com dinheiro. */
    static long totalCents(List<ItemRequest> items) {
        long total = 0;
        for (ItemRequest item : items) {
            total = Math.addExact(total, Math.multiplyExact((long) item.quantity(), item.unitPriceCents()));
        }
        return total;
    }
}
