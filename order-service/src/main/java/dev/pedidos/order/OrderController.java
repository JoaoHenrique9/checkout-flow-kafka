package dev.pedidos.order;

import dev.pedidos.order.OrderDtos.CreateOrderRequest;
import dev.pedidos.order.OrderDtos.OrderView;
import dev.pedidos.order.OrderService.CreateResult;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderService orders;

    public OrderController(OrderService orders) {
        this.orders = orders;
    }

    /**
     * 202: o pedido foi aceito, mas o resultado da saga e assincrono. Consulte o GET.
     *
     * Idempotency-Key e obrigatorio. Repetir a mesma chave com o mesmo payload devolve o mesmo orderId
     * e o status atual do pedido, sem criar outro. A mesma chave com payload diferente devolve 422.
     */
    @PostMapping
    public ResponseEntity<Map<String, Object>> create(
            @RequestHeader(name = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestBody CreateOrderRequest request) {
        CreateResult result = orders.create(idempotencyKey, request);
        String status = orders.statusOf(result.orderId()).orElse("PENDING");
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body(Map.of("orderId", result.orderId(), "status", status));
    }

    @GetMapping("/{id}")
    public OrderView get(@PathVariable UUID id) {
        return orders.find(id).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }
}
