package dev.pedidos.order;

import dev.pedidos.events.OrderCancelled;
import dev.pedidos.events.OrderConfirmed;
import dev.pedidos.events.OrderCreated;
import dev.pedidos.events.OrderItem;
import dev.pedidos.order.OrderDtos.CreateOrderRequest;
import dev.pedidos.order.OrderDtos.ItemRequest;
import dev.pedidos.order.OrderDtos.OrderView;
import dev.pedidos.outbox.OutboxPublisher;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);
    private static final String AGGREGATE = "order";

    private final JdbcTemplate jdbc;
    private final OutboxPublisher outbox;

    public OrderService(JdbcTemplate jdbc, OutboxPublisher outbox) {
        this.jdbc = jdbc;
        this.outbox = outbox;
    }

    /** Pedido + evento OrderCreated na mesma transacao (outbox). */
    @Transactional
    public UUID create(CreateOrderRequest request) {
        validate(request);
        long total = OrderMath.totalCents(request.items());
        UUID id = UUID.randomUUID();

        jdbc.update("insert into orders (id, customer_id, total_cents, status) values (?, ?, ?, 'PENDING')",
                id, request.customerId(), total);
        for (ItemRequest item : request.items()) {
            jdbc.update("insert into order_items (order_id, sku, quantity, unit_price_cents) values (?, ?, ?, ?)",
                    id, item.sku(), item.quantity(), item.unitPriceCents());
        }

        List<OrderItem> avroItems = request.items().stream()
                .map(i -> OrderItem.newBuilder()
                        .setSku(i.sku())
                        .setQuantity(i.quantity())
                        .setUnitPriceCents(i.unitPriceCents())
                        .build())
                .toList();

        outbox.publish(AGGREGATE, id.toString(), "order.created", OrderCreated.newBuilder()
                .setOrderId(id.toString())
                .setCustomerId(request.customerId())
                .setItems(avroItems)
                .setTotalCents(total)
                .setCreatedAt(Instant.now().toEpochMilli())
                .build());

        log.info("Pedido {} criado (total {} centavos)", id, total);
        return id;
    }

    /**
     * Transicao PENDING -> CONFIRMED. O "where status = 'PENDING'" torna o metodo idempotente:
     * uma mensagem entregue duas vezes (at-least-once) nao gera um segundo evento.
     */
    @Transactional
    public void confirm(String orderId) {
        UUID id = UUID.fromString(orderId);
        int updated = jdbc.update("update orders set status = 'CONFIRMED' where id = ? and status = 'PENDING'", id);
        if (updated == 0) {
            log.info("Confirmacao ignorada para o pedido {} (ja processado ou inexistente)", orderId);
            return;
        }
        Map<String, Object> row = jdbc.queryForMap(
                "select customer_id, total_cents from orders where id = ?", id);
        outbox.publish(AGGREGATE, orderId, "order.confirmed", OrderConfirmed.newBuilder()
                .setOrderId(orderId)
                .setCustomerId((String) row.get("customer_id"))
                .setTotalCents(((Number) row.get("total_cents")).longValue())
                .setConfirmedAt(Instant.now().toEpochMilli())
                .build());
        log.info("Pedido {} confirmado", orderId);
    }

    /** Transicao PENDING -> CANCELLED (compensacao da saga). Idempotente pelo mesmo motivo. */
    @Transactional
    public void cancel(String orderId, String reason) {
        UUID id = UUID.fromString(orderId);
        int updated = jdbc.update(
                "update orders set status = 'CANCELLED', reason = ? where id = ? and status = 'PENDING'", reason, id);
        if (updated == 0) {
            log.info("Cancelamento ignorado para o pedido {} (ja processado ou inexistente)", orderId);
            return;
        }
        String customerId = jdbc.queryForObject("select customer_id from orders where id = ?", String.class, id);
        outbox.publish(AGGREGATE, orderId, "order.cancelled", OrderCancelled.newBuilder()
                .setOrderId(orderId)
                .setCustomerId(customerId)
                .setReason(reason)
                .setCancelledAt(Instant.now().toEpochMilli())
                .build());
        log.info("Pedido {} cancelado: {}", orderId, reason);
    }

    public Optional<OrderView> find(UUID id) {
        List<OrderView> orders = jdbc.query(
                "select customer_id, total_cents, status, reason from orders where id = ?",
                (rs, n) -> new OrderView(id, rs.getString("customer_id"), rs.getLong("total_cents"),
                        rs.getString("status"), rs.getString("reason"), List.of()),
                id);
        if (orders.isEmpty()) {
            return Optional.empty();
        }
        List<ItemRequest> items = jdbc.query(
                "select sku, quantity, unit_price_cents from order_items where order_id = ? order by id",
                (rs, n) -> new ItemRequest(rs.getString("sku"), rs.getInt("quantity"), rs.getLong("unit_price_cents")),
                id);
        OrderView base = orders.get(0);
        return Optional.of(new OrderView(base.id(), base.customerId(), base.totalCents(), base.status(),
                base.reason(), items));
    }

    private void validate(CreateOrderRequest request) {
        if (request == null || request.customerId() == null || request.customerId().isBlank()
                || request.items() == null || request.items().isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "customerId e items sao obrigatorios");
        }
        for (ItemRequest item : request.items()) {
            if (item.sku() == null || item.sku().isBlank() || item.quantity() <= 0 || item.unitPriceCents() <= 0) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "cada item precisa de sku, quantity > 0 e unitPriceCents > 0");
            }
        }
    }
}
