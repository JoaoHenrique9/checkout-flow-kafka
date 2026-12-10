package dev.pedidos.analytics;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Interactive Queries: le o estado local do Streams direto, sem passar por banco. */
@RestController
public class SalesController {

    /** Tamanho da janela da topologia (SalesTopology: TimeWindows de 1 minuto). */
    private static final long WINDOW_MILLIS = Duration.ofMinutes(1).toMillis();

    private final StreamsBuilderFactoryBean streamsFactory;

    public SalesController(StreamsBuilderFactoryBean streamsFactory) {
        this.streamsFactory = streamsFactory;
    }

    @GetMapping("/analytics/sales-per-minute")
    public List<Map<String, Object>> salesPerMinute(@RequestParam(defaultValue = "60") int lastMinutes) {
        KafkaStreams streams = streamsFactory.getKafkaStreams();
        if (streams == null || streams.state() != KafkaStreams.State.RUNNING) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Streams ainda nao esta RUNNING");
        }
        try {
            ReadOnlyWindowStore<String, Long> revenue = streams.store(StoreQueryParameters.fromNameAndType(
                    SalesTopology.SALES_STORE, QueryableStoreTypes.windowStore()));
            ReadOnlyWindowStore<String, Long> orders = streams.store(StoreQueryParameters.fromNameAndType(
                    SalesTopology.ORDERS_STORE, QueryableStoreTypes.windowStore()));

            Instant to = Instant.now();
            Instant from = to.minus(Duration.ofMinutes(lastMinutes));

            List<Map<String, Object>> result = new ArrayList<>();
            try (WindowStoreIterator<Long> it = revenue.fetch("all", from, to)) {
                while (it.hasNext()) {
                    KeyValue<Long, Long> entry = it.next();
                    Long count = orders.fetch("all", entry.key);
                    result.add(Map.of(
                            "windowStart", Instant.ofEpochMilli(entry.key).toString(),
                            "windowEnd", Instant.ofEpochMilli(entry.key + WINDOW_MILLIS).toString(),
                            "revenueCents", entry.value,
                            "orders", count == null ? 0L : count));
                }
            }
            return result;
        } catch (InvalidStateStoreException e) {
            // acontece durante rebalance: o cliente deve tentar de novo
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Estado em migracao, tente novamente");
        }
    }
}
