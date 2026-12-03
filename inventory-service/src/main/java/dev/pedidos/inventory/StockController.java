package dev.pedidos.inventory;

import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class StockController {

    private final InventoryService inventory;

    public StockController(InventoryService inventory) {
        this.inventory = inventory;
    }

    /** Util na demo: veja o estoque cair na reserva e voltar na compensacao. */
    @GetMapping("/stock")
    public List<Map<String, Object>> stock() {
        return inventory.stock();
    }
}
