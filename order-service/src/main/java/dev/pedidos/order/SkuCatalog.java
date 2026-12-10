package dev.pedidos.order;

import dev.pedidos.order.OrderDtos.ItemRequest;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpStatus;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import org.springframework.web.server.ResponseStatusException;

/**
 * M-02: consulta ao inventory-service quais SKUs existem, antes de gravar o pedido.
 * O estoque e dono do catalogo (tabela stock), entao a validacao e feita la, sem ler o schema dele.
 */
@Component
public class SkuCatalog {

    private final RestClient inventory;

    public SkuCatalog(@Value("${inventory.url}") String inventoryUrl, RestClient.Builder builder) {
        // OBS-03 / REC-03: sem timeout, uma queda do inventory (host que nao responde) segurava o POST
        // por ~2 minutos antes do 503. Com timeout curto a falha volta em segundos.
        SimpleClientHttpRequestFactory requests = new SimpleClientHttpRequestFactory();
        requests.setConnectTimeout(Duration.ofSeconds(2));
        requests.setReadTimeout(Duration.ofSeconds(3));
        this.inventory = builder.baseUrl(inventoryUrl).requestFactory(requests).build();
    }

    /** Linha de GET /stock do inventory-service. */
    record StockLine(String sku, long available) {}

    /**
     * SKUs conhecidos pelo inventory. Se o inventory estiver fora, nao ha como validar: responde 503
     * e o pedido nao e gravado (antes o pedido era aceito e so falhava depois, na saga).
     */
    public Set<String> knownSkus() {
        try {
            List<StockLine> lines = inventory.get()
                    .uri("/stock")
                    .retrieve()
                    .body(new ParameterizedTypeReference<List<StockLine>>() {});
            if (lines == null) {
                throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "catalogo de SKUs indisponivel");
            }
            return lines.stream().map(StockLine::sku).collect(Collectors.toUnmodifiableSet());
        } catch (RestClientException e) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "catalogo de SKUs indisponivel", e);
        }
    }

    /** SKUs dos itens que nao existem no catalogo, sem repeticao e na ordem do pedido. */
    static List<String> unknownSkus(List<ItemRequest> items, Set<String> known) {
        return items.stream()
                .map(ItemRequest::sku)
                .distinct()
                .filter(sku -> !known.contains(sku))
                .toList();
    }
}
