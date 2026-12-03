package dev.pedidos.payment;

import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Endpoint de caos para a demo.
 *   curl -X POST localhost:8083/chaos -H "Content-Type: application/json" -d '{"latencyMs":3000,"failureRate":0.3}'
 */
@RestController
@RequestMapping("/chaos")
public class ChaosController {

    public record ChaosRequest(long latencyMs, double failureRate) {}

    private final ChaosState chaos;

    public ChaosController(ChaosState chaos) {
        this.chaos = chaos;
    }

    @GetMapping
    public Map<String, Object> current() {
        return Map.of("latencyMs", chaos.latencyMs(), "failureRate", chaos.failureRate());
    }

    @PostMapping
    public Map<String, Object> update(@RequestBody ChaosRequest request) {
        try {
            chaos.update(request.latencyMs(), request.failureRate());
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage());
        }
        return current();
    }
}
