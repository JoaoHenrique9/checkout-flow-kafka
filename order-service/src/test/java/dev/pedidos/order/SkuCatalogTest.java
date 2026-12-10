package dev.pedidos.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withServerError;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

import dev.pedidos.order.OrderDtos.ItemRequest;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;
import org.springframework.web.server.ResponseStatusException;

class SkuCatalogTest {

    private static final String STOCK_JSON = """
            [{"sku":"SKU-001","available":96},{"sku":"SKU-002","available":98},{"sku":"SKU-RARE","available":2}]
            """;

    @Test
    void sinalizaSomenteOsSkusQueNaoExistemSemRepeticao() {
        List<ItemRequest> items = List.of(
                new ItemRequest("SKU-001", 1, 100),
                new ItemRequest("SKU-NOPE", 1, 100),
                new ItemRequest("SKU-NOPE", 2, 100),
                new ItemRequest("SKU-002", 1, 100));

        assertThat(SkuCatalog.unknownSkus(items, Set.of("SKU-001", "SKU-002")))
                .containsExactly("SKU-NOPE");
    }

    @Test
    void todosConhecidosNaoGeraNenhumDesconhecido() {
        List<ItemRequest> items = List.of(new ItemRequest("SKU-001", 1, 100));

        assertThat(SkuCatalog.unknownSkus(items, Set.of("SKU-001"))).isEmpty();
    }

    @Test
    void leOsSkusDoEstoqueDoInventory() {
        RestClient.Builder builder = RestClient.builder();
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        server.expect(requestTo("http://inventory.test/stock"))
                .andRespond(withSuccess(STOCK_JSON, MediaType.APPLICATION_JSON));

        SkuCatalog catalog = new SkuCatalog("http://inventory.test", builder);

        assertThat(catalog.knownSkus()).containsExactlyInAnyOrder("SKU-001", "SKU-002", "SKU-RARE");
        server.verify();
    }

    @Test
    void inventoryComErroDeServidorVira503ParaNaoAceitarPedidoSemValidar() {
        RestClient.Builder builder = RestClient.builder();
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        server.expect(requestTo("http://inventory.test/stock")).andRespond(withServerError());

        SkuCatalog catalog = new SkuCatalog("http://inventory.test", builder);

        assertThatThrownBy(catalog::knownSkus)
                .isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode())
                .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }
}
