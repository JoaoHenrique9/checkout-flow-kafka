package dev.pedidos.inventory;

import dev.pedidos.events.OrderCreated;
import dev.pedidos.events.OrderItem;
import dev.pedidos.events.StockFailed;
import dev.pedidos.events.StockReleased;
import dev.pedidos.events.StockReserved;
import dev.pedidos.outbox.OutboxPublisher;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);
    private static final String AGGREGATE = "inventory";

    private final JdbcTemplate jdbc;
    private final OutboxPublisher outbox;

    public InventoryService(JdbcTemplate jdbc, OutboxPublisher outbox) {
        this.jdbc = jdbc;
        this.outbox = outbox;
    }

    /**
     * Reserva estoque para um pedido. Tudo (reserva, estoque, evento na outbox) acontece em uma
     * unica transacao.
     *
     * Idempotencia: a chave primaria de reservation(order_id) impede processar o mesmo pedido
     * duas vezes. Se a mensagem chegar duplicada, o insert nao grava nada e retornamos.
     */
    @Transactional
    public void reserve(OrderCreated event) {
        String orderId = event.getOrderId();

        int inserted = jdbc.update(
                "insert into reservation (order_id, status) values (?, 'PENDING') on conflict do nothing", orderId);
        if (inserted == 0) {
            log.info("Reserva ignorada para o pedido {} (mensagem duplicada)", orderId);
            return;
        }

        // Soma SKUs repetidos e usa TreeMap para travar as linhas sempre na mesma ordem
        // (ordem deterministica evita deadlock entre pedidos concorrentes).
        Map<String, Integer> wanted = new TreeMap<>();
        for (OrderItem item : event.getItems()) {
            wanted.merge(item.getSku(), item.getQuantity(), Integer::sum);
        }

        String failure = null;
        for (Map.Entry<String, Integer> entry : wanted.entrySet()) {
            List<Integer> available = jdbc.query(
                    "select available from stock where sku = ? for update",
                    (rs, n) -> rs.getInt(1), entry.getKey());
            if (available.isEmpty()) {
                failure = "SKU desconhecido: " + entry.getKey();
                break;
            }
            if (available.get(0) < entry.getValue()) {
                failure = "Estoque insuficiente para " + entry.getKey()
                        + " (pedido " + entry.getValue() + ", disponivel " + available.get(0) + ")";
                break;
            }
        }

        if (failure != null) {
            jdbc.update("update reservation set status = 'FAILED' where order_id = ?", orderId);
            outbox.publish(AGGREGATE, orderId, "inventory.failed", StockFailed.newBuilder()
                    .setOrderId(orderId)
                    .setReason(failure)
                    .build());
            log.info("Reserva falhou para o pedido {}: {}", orderId, failure);
            return;
        }

        for (Map.Entry<String, Integer> entry : wanted.entrySet()) {
            jdbc.update("update stock set available = available - ? where sku = ?", entry.getValue(), entry.getKey());
            jdbc.update("insert into reservation_item (order_id, sku, quantity) values (?, ?, ?)",
                    orderId, entry.getKey(), entry.getValue());
        }
        jdbc.update("update reservation set status = 'RESERVED' where order_id = ?", orderId);
        outbox.publish(AGGREGATE, orderId, "inventory.reserved", StockReserved.newBuilder()
                .setOrderId(orderId)
                .setCustomerId(event.getCustomerId())
                .setTotalCents(event.getTotalCents())
                .build());
        log.info("Estoque reservado para o pedido {}", orderId);
    }

    /**
     * Compensacao da saga: devolve o estoque quando o pagamento falha.
     * So age sobre reservas em RESERVED, entao repetir a mensagem nao devolve duas vezes.
     */
    @Transactional
    public void release(String orderId) {
        int updated = jdbc.update(
                "update reservation set status = 'RELEASED' where order_id = ? and status = 'RESERVED'", orderId);
        if (updated == 0) {
            log.info("Devolucao ignorada para o pedido {} (sem reserva ativa)", orderId);
            return;
        }
        jdbc.update("""
                update stock s set available = s.available + r.quantity
                from reservation_item r
                where r.order_id = ? and r.sku = s.sku
                """, orderId);
        outbox.publish(AGGREGATE, orderId, "inventory.released", StockReleased.newBuilder()
                .setOrderId(orderId)
                .build());
        log.info("Estoque devolvido para o pedido {}", orderId);
    }

    public List<Map<String, Object>> stock() {
        return jdbc.queryForList("select sku, available from stock order by sku");
    }
}
