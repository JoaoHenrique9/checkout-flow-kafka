package dev.pedidos.order;

import static org.assertj.core.api.Assertions.assertThat;

import dev.pedidos.order.OrderDtos.CreateOrderRequest;
import dev.pedidos.order.OrderDtos.ItemRequest;
import java.util.List;
import org.junit.jupiter.api.Test;

class IdempotencyHashTest {

    private static CreateOrderRequest order(String customer, int quantity, long price) {
        return new CreateOrderRequest(customer, List.of(new ItemRequest("SKU-001", quantity, price)));
    }

    @Test
    void mesmo_payload_gera_o_mesmo_hash() {
        assertThat(OrderService.requestHash(order("cliente-1", 2, 1500)))
                .isEqualTo(OrderService.requestHash(order("cliente-1", 2, 1500)));
    }

    @Test
    void qualquer_campo_alterado_muda_o_hash() {
        String base = OrderService.requestHash(order("cliente-1", 2, 1500));
        assertThat(OrderService.requestHash(order("cliente-2", 2, 1500))).isNotEqualTo(base);
        assertThat(OrderService.requestHash(order("cliente-1", 3, 1500))).isNotEqualTo(base);
        assertThat(OrderService.requestHash(order("cliente-1", 2, 1501))).isNotEqualTo(base);
    }

    @Test
    void ordem_dos_itens_e_relevante_para_o_hash() {
        CreateOrderRequest ab = new CreateOrderRequest("c", List.of(
                new ItemRequest("A", 1, 100), new ItemRequest("B", 1, 200)));
        CreateOrderRequest ba = new CreateOrderRequest("c", List.of(
                new ItemRequest("B", 1, 200), new ItemRequest("A", 1, 100)));
        assertThat(OrderService.requestHash(ab)).isNotEqualTo(OrderService.requestHash(ba));
    }
}
