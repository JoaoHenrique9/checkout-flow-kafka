package dev.pedidos.notification;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * "Envia" a notificacao (so registra em log) com duas caracteristicas para a demo:
 *
 * 1. Idempotencia: a chave orderId:tipo e marcada SO DEPOIS do envio bem-sucedido, entao um
 *    reprocessamento nao notifica o cliente duas vezes.
 *    Limite: o controle fica em memoria e some no restart. Em producao seria uma tabela ou
 *    cache persistente (o inventory-service mostra a versao com banco).
 *
 * 2. Falha simulada: customerId que comeca com "boom" sempre falha. Isso exercita os
 *    topicos de retry (com backoff) e, esgotadas as tentativas, a DLT.
 */
@Component
public class NotificationSender {

    private static final Logger log = LoggerFactory.getLogger(NotificationSender.class);

    private final Set<String> alreadySent = ConcurrentHashMap.newKeySet();

    public void send(String dedupeKey, String customerId, String message) {
        if (customerId.startsWith("boom")) {
            throw new IllegalStateException("Falha simulada no provedor de notificacao para " + customerId);
        }
        if (alreadySent.contains(dedupeKey)) {
            log.info("Notificacao {} ja enviada, ignorando duplicata", dedupeKey);
            return;
        }
        log.info("Notificacao enviada a {}: {}", customerId, message);
        alreadySent.add(dedupeKey);
    }
}
