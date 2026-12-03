package dev.pedidos.payment;

import dev.pedidos.events.PaymentApproved;
import dev.pedidos.events.PaymentFailed;
import dev.pedidos.events.StockReserved;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Exactly-once (consume -> process -> produce).
 *
 * Como o producer tem transaction-id-prefix, o container abre uma transacao Kafka por mensagem:
 * o envio do resultado e o commit do offset de entrada acontecem atomicamente. Se o processo
 * cair no meio, a transacao e abortada, o consumidor (read_committed) nunca ve o resultado
 * parcial e a mensagem de entrada e reprocessada do zero.
 *
 * Limite honesto: a garantia vale para Kafka -> Kafka. Efeitos externos (HTTP, banco) nao
 * entram na transacao e continuam exigindo idempotencia.
 */
@Component
public class PaymentListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentListener.class);

    private final KafkaTemplate<String, Object> kafka;
    private final ChaosState chaos;

    public PaymentListener(KafkaTemplate<String, Object> kafka, ChaosState chaos) {
        this.kafka = kafka;
        this.chaos = chaos;
    }

    @KafkaListener(topics = "inventory.reserved")
    void onStockReserved(StockReserved event) throws InterruptedException {
        if (chaos.latencyMs() > 0) {
            Thread.sleep(chaos.latencyMs());
        }

        String orderId = event.getOrderId();
        var decision = PaymentPolicy.decide(event.getTotalCents(), chaos.failureRate(),
                () -> ThreadLocalRandom.current().nextDouble());

        if (decision.approved()) {
            kafka.send("payment.approved", orderId, PaymentApproved.newBuilder()
                    .setOrderId(orderId)
                    .setPaymentId(UUID.randomUUID().toString())
                    .build());
            log.info("Pagamento aprovado para o pedido {}", orderId);
        } else {
            kafka.send("payment.failed", orderId, PaymentFailed.newBuilder()
                    .setOrderId(orderId)
                    .setReason(decision.reason())
                    .build());
            log.info("Pagamento recusado para o pedido {}: {}", orderId, decision.reason());
        }
    }
}
