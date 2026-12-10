package dev.pedidos.analytics;

import static org.assertj.core.api.Assertions.assertThat;

import dev.pedidos.events.OrderConfirmed;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.apache.kafka.streams.state.WindowStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Testa a janela de 1 minuto de ponta a ponta na topologia: o que sai em analytics.sales-per-minute
 * deve estar, com o mesmo valor, no store que a API consulta (SalesController). Esse e o caminho do A-01.
 */
class SalesTopologyTest {

    private static final String MOCK_REGISTRY = "mock://sales-topology-test";
    private static final Instant T_2040_49 = Instant.parse("2026-12-09T20:40:49Z");
    private static final Instant T_2040_55 = Instant.parse("2026-12-09T20:40:55Z");
    private static final Instant T_2041_10 = Instant.parse("2026-12-09T20:41:10Z");

    private TopologyTestDriver driver;
    private TestInputTopic<String, OrderConfirmed> confirmed;
    private TestOutputTopic<String, Long> salesOut;
    private SpecificAvroSerde<OrderConfirmed> confirmedSerde;

    @BeforeEach
    void setUp() {
        StreamsBuilder builder = new StreamsBuilder();
        new SalesTopology().salesStream(builder, MOCK_REGISTRY);

        Properties props = new Properties();
        props.put("application.id", "analytics-service-test");
        props.put("bootstrap.servers", "dummy:9092");
        props.put("schema.registry.url", MOCK_REGISTRY);
        driver = new TopologyTestDriver(builder.build(), props);

        confirmedSerde = new SpecificAvroSerde<>();
        confirmedSerde.configure(Map.of("schema.registry.url", MOCK_REGISTRY), false);
        confirmed = driver.createInputTopic("order.confirmed", Serdes.String().serializer(),
                confirmedSerde.serializer());
        salesOut = driver.createOutputTopic("analytics.sales-per-minute", Serdes.String().deserializer(),
                Serdes.Long().deserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    private void confirm(String orderId, long totalCents, Instant at) {
        OrderConfirmed event = OrderConfirmed.newBuilder()
                .setOrderId(orderId)
                .setCustomerId("cliente-teste")
                .setTotalCents(totalCents)
                .setConfirmedAt(at.toEpochMilli())
                .build();
        confirmed.pipeInput(orderId, event, at);
    }

    /** Le o store exatamente como o SalesController faz: fetch("all", from, to). */
    private List<KeyValue<Long, Long>> storeWindows(Instant from, Instant to) {
        WindowStore<String, Long> revenue = driver.getWindowStore(SalesTopology.SALES_STORE);
        List<KeyValue<Long, Long>> windows = new ArrayList<>();
        try (WindowStoreIterator<Long> it = revenue.fetch("all", from, to)) {
            while (it.hasNext()) {
                windows.add(it.next());
            }
        }
        return windows;
    }

    @Test
    void uma_venda_aparece_na_janela_do_topico_e_no_store() {
        confirm("pedido-1", 4000, T_2040_49);

        List<KeyValue<String, Long>> emitted = salesOut.readKeyValuesToList();
        assertThat(emitted).containsExactly(KeyValue.pair("2026-12-09T20:40:00Z", 4000L));

        List<KeyValue<Long, Long>> windows = storeWindows(Instant.parse("2026-12-09T20:00:00Z"),
                Instant.parse("2026-12-09T21:00:00Z"));
        assertThat(windows).hasSize(1);
        assertThat(windows.get(0).key).isEqualTo(Instant.parse("2026-12-09T20:40:00Z").toEpochMilli());
        assertThat(windows.get(0).value).isEqualTo(4000L);
    }

    @Test
    void vendas_do_mesmo_minuto_somam_no_store_e_janelas_diferentes_ficam_separadas() {
        confirm("pedido-1", 4000, T_2040_49);
        confirm("pedido-2", 100, T_2040_55);
        confirm("pedido-3", 2900, T_2041_10);

        List<KeyValue<Long, Long>> windows = storeWindows(Instant.parse("2026-12-09T20:00:00Z"),
                Instant.parse("2026-12-09T21:00:00Z"));
        assertThat(windows).hasSize(2);
        assertThat(windows.get(0).value).isEqualTo(4100L);
        assertThat(windows.get(1).value).isEqualTo(2900L);
    }

    /**
     * A-01: o store precisa guardar janelas por horas, nao so o minuto corrente. Sem retencao explicita,
     * o Streams retem apenas o tamanho da janela (1 min), e a API perde todas as janelas antigas.
     */
    @Test
    void store_mantem_janelas_antigas_para_a_api_consultar() {
        // Mesmo padrao do QA: uma janela antiga (01:37) e uma recente (18:23), com ~17h de diferenca.
        confirm("pedido-1", 4000, Instant.parse("2026-12-09T01:37:10Z"));
        confirm("pedido-2", 2500, Instant.parse("2026-12-09T18:23:30Z"));

        List<KeyValue<Long, Long>> windows = storeWindows(Instant.parse("2026-12-08T00:00:00Z"),
                Instant.parse("2026-12-09T23:59:59Z"));
        assertThat(windows).extracting(kv -> kv.value).containsExactly(4000L, 2500L);
    }

    @Test
    void janela_do_topico_e_a_mesma_que_o_store_expoe() {
        confirm("pedido-1", 4000, T_2040_49);
        confirm("pedido-2", 100, T_2040_55);

        KeyValue<String, Long> lastEmitted = salesOut.readKeyValuesToList().get(1);
        List<KeyValue<Long, Long>> windows = storeWindows(Instant.parse("2026-12-09T20:00:00Z"),
                Instant.parse("2026-12-09T21:00:00Z"));
        assertThat(Instant.ofEpochMilli(windows.get(0).key).toString()).isEqualTo(lastEmitted.key);
        assertThat(windows.get(0).value).isEqualTo(lastEmitted.value);
    }
}
