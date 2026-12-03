package dev.pedidos.payment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class PaymentPolicyTest {

    @Test
    void aprovaValorDentroDoLimiteSemCaos() {
        var decision = PaymentPolicy.decide(10_000, 0.0, () -> 0.0);

        assertTrue(decision.approved());
    }

    @Test
    void recusaValorAcimaDoLimite() {
        var decision = PaymentPolicy.decide(PaymentPolicy.LIMIT_CENTS + 1, 0.0, () -> 0.99);

        assertFalse(decision.approved());
        assertEquals("Limite excedido", decision.reason());
    }

    @Test
    void falhaSimuladaRespeitaATaxaConfigurada() {
        assertFalse(PaymentPolicy.decide(10_000, 0.3, () -> 0.1).approved());
        assertTrue(PaymentPolicy.decide(10_000, 0.3, () -> 0.9).approved());
    }
}
