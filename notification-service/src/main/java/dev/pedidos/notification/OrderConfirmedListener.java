package dev.pedidos.notification;

import dev.pedidos.events.OrderConfirmed;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

/**
 * Retry nao bloqueante: em vez de segurar a particao esperando o backoff, a mensagem que falha
 * vai para order.confirmed-retry-0, -retry-1, -retry-2 (atrasos de 2s, 4s, 8s) e depois para
 * order.confirmed-dlt. As demais mensagens da particao continuam fluindo.
 *
 * Trade-off: a ordem entre mensagens da mesma chave nao e garantida durante o retry.
 */
@Component
public class OrderConfirmedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderConfirmedListener.class);

    private final NotificationSender sender;

    public OrderConfirmedListener(NotificationSender sender) {
        this.sender = sender;
    }

    @RetryableTopic(
            attempts = "4",
            numPartitions = "3",
            replicationFactor = "1",
            backoff = @Backoff(delay = 2000, multiplier = 2.0),
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE)
    @KafkaListener(topics = "order.confirmed")
    void onOrderConfirmed(OrderConfirmed event) {
        sender.send(event.getOrderId() + ":confirmed", event.getCustomerId(),
                "Pedido " + event.getOrderId() + " confirmado");
    }

    @DltHandler
    void onDeadLetter(OrderConfirmed event, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.error("DLT {}: notificacao do pedido {} desistida apos todas as tentativas. Requer acao manual.",
                topic, event.getOrderId());
    }
}
