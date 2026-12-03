package dev.pedidos.payment;

import org.springframework.stereotype.Component;

/** Estado mutavel de caos, alterado em runtime pelo ChaosController. */
@Component
public class ChaosState {

    private volatile long latencyMs = 0;
    private volatile double failureRate = 0.0;

    public long latencyMs() {
        return latencyMs;
    }

    public double failureRate() {
        return failureRate;
    }

    public void update(long latencyMs, double failureRate) {
        if (latencyMs < 0 || latencyMs > 30_000) {
            throw new IllegalArgumentException("latencyMs deve estar entre 0 e 30000");
        }
        if (failureRate < 0 || failureRate > 1) {
            throw new IllegalArgumentException("failureRate deve estar entre 0 e 1");
        }
        this.latencyMs = latencyMs;
        this.failureRate = failureRate;
    }
}
