package dev.pedidos.notification;

import dev.pedidos.events.OrderCancelled;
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

/** Mesma estrategia de retry do OrderConfirmedListener (um @DltHandler por classe). */
@Component
public class OrderCancelledListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCancelledListener.class);

    private final NotificationSender sender;

    public OrderCancelledListener(NotificationSender sender) {
        this.sender = sender;
    }

    @RetryableTopic(
            attempts = "4",
            numPartitions = "3",
            replicationFactor = "1",
            backoff = @Backoff(delay = 2000, multiplier = 2.0),
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE)
    @KafkaListener(topics = "order.cancelled")
    void onOrderCancelled(OrderCancelled event) {
        sender.send(event.getOrderId() + ":cancelled", event.getCustomerId(),
                "Pedido " + event.getOrderId() + " cancelado: " + event.getReason());
    }

    @DltHandler
    void onDeadLetter(OrderCancelled event, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.error("DLT {}: notificacao de cancelamento do pedido {} desistida apos todas as tentativas.",
                topic, event.getOrderId());
    }
}
