package dev.pedidos.payment;

import java.util.function.DoubleSupplier;

/** Regra de decisao do gateway simulado. Separada do listener para ser testavel sem Kafka. */
final class PaymentPolicy {

    /** Acima disso o pagamento e recusado (R$ 10.000,00). */
    static final long LIMIT_CENTS = 1_000_000;

    record Decision(boolean approved, String reason) {
        static Decision approve() {
            return new Decision(true, null);
        }

        static Decision decline(String reason) {
            return new Decision(false, reason);
        }
    }

    private PaymentPolicy() {}

    static Decision decide(long totalCents, double failureRate, DoubleSupplier random) {
        if (totalCents > LIMIT_CENTS) {
            return Decision.decline("Limite excedido");
        }
        if (failureRate > 0 && random.getAsDouble() < failureRate) {
            return Decision.decline("Recusado pelo emissor (falha simulada)");
        }
        return Decision.approve();
    }
}
