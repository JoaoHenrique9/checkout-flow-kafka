package dev.pedidos.order;

import dev.pedidos.events.PaymentApproved;
import dev.pedidos.events.PaymentFailed;
import dev.pedidos.events.StockFailed;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Participante da saga coreografada: reage aos eventos dos outros servicos.
 * Todas as mensagens usam orderId como chave, entao os eventos de um mesmo pedido
 * ficam na mesma particao e sao processados em ordem.
 */
@Component
public class SagaListeners {

    private final OrderService orders;

    public SagaListeners(OrderService orders) {
        this.orders = orders;
    }

    @KafkaListener(topics = "payment.approved")
    void onPaymentApproved(PaymentApproved event) {
        orders.confirm(event.getOrderId());
    }

    @KafkaListener(topics = "payment.failed")
    void onPaymentFailed(PaymentFailed event) {
        orders.cancel(event.getOrderId(), "PAGAMENTO: " + event.getReason());
    }

    @KafkaListener(topics = "inventory.failed")
    void onStockFailed(StockFailed event) {
        orders.cancel(event.getOrderId(), "ESTOQUE: " + event.getReason());
    }
}
