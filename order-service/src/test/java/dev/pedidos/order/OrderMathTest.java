package dev.pedidos.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.pedidos.order.OrderDtos.ItemRequest;
import java.util.List;
import org.junit.jupiter.api.Test;

class OrderMathTest {

    @Test
    void somaQuantidadeVezesPrecoDeTodosOsItens() {
        List<ItemRequest> items = List.of(
                new ItemRequest("SKU-001", 2, 1500),
                new ItemRequest("SKU-002", 1, 999));

        assertEquals(3999, OrderMath.totalCents(items));
    }

    @Test
    void estouroDeLongNaoPassaEmSilencio() {
        List<ItemRequest> items = List.of(new ItemRequest("SKU-001", Integer.MAX_VALUE, Long.MAX_VALUE));

        assertThrows(ArithmeticException.class, () -> OrderMath.totalCents(items));
    }
}
