package dev.pedidos.notification;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class NotificationSenderTest {

    private final NotificationSender sender = new NotificationSender();

    @Test
    void mensagemDuplicadaNaoQuebra() {
        sender.send("o1:confirmed", "cliente-1", "ok");

        assertDoesNotThrow(() -> sender.send("o1:confirmed", "cliente-1", "ok"));
    }

    @Test
    void clienteBoomSempreFalhaParaExercitarRetryEDlt() {
        assertThrows(IllegalStateException.class, () -> sender.send("o2:confirmed", "boom-1", "ok"));
        assertThrows(IllegalStateException.class, () -> sender.send("o2:confirmed", "boom-1", "ok"));
    }
}
