package dev.pedidos.order;

import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Limpeza periodica das chaves de Idempotency-Key. Depois de 24h o cliente nao deve mais repetir a
 * requisicao com a mesma chave, entao a linha pode sair da tabela sem afetar os pedidos.
 */
@Component
public class IdempotencyKeyCleanup {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyKeyCleanup.class);
    static final Duration RETENTION = Duration.ofHours(24);

    private final OrderService orders;

    public IdempotencyKeyCleanup(OrderService orders) {
        this.orders = orders;
    }

    @Scheduled(fixedDelayString = "PT1H", initialDelayString = "PT5M")
    public void purge() {
        int removed = orders.purgeIdempotencyKeysOlderThan(RETENTION);
        if (removed > 0) {
            log.info("Limpeza de Idempotency-Key: {} chaves antigas removidas", removed);
        }
    }
}
