package dev.pedidos.analytics;

import dev.pedidos.events.OrderConfirmed;
import dev.pedidos.events.OrderCreated;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.kstream.TimeWindowedKStream;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

/**
 * Topologia do Kafka Streams.
 *
 *  order.confirmed --groupBy("all")--> janela de 1 min --> receita (store sales-per-minute)
 *                                                      \-> contagem (store orders-per-minute)
 *                                                      \-> topico analytics.sales-per-minute
 *
 *  order.created JOIN order.confirmed (janela de 15 min, mesma chave orderId)
 *                  --> tempo ate a confirmacao em ms --> topico analytics.confirmation-latency
 *
 * O join stream-stream exige co-particionamento: os dois topicos tem 3 particoes e a chave
 * (orderId) e a mesma, entao o par do mesmo pedido cai na mesma tarefa.
 */
@Configuration
@EnableKafkaStreams
public class SalesTopology {

    public static final String SALES_STORE = "sales-per-minute";
    public static final String ORDERS_STORE = "orders-per-minute";

    /**
     * A-01: sem retencao explicita, o store de janelas guarda so o tamanho da janela (1 min) e a API
     * perde todas as janelas antigas (o changelog fica com 1 dia, mas o store ja descartou o resto).
     * Retencao de 1 dia mantem o historico que a API consulta (lastMinutes ate 1440).
     */
    public static final Duration STORE_RETENTION = Duration.ofDays(1);

    @Bean
    KStream<String, OrderConfirmed> salesStream(StreamsBuilder builder,
                                                @Value("${schema.registry.url}") String schemaRegistryUrl) {
        Map<String, String> serdeConfig = Map.of("schema.registry.url", schemaRegistryUrl);

        SpecificAvroSerde<OrderCreated> createdSerde = new SpecificAvroSerde<>();
        createdSerde.configure(serdeConfig, false);
        SpecificAvroSerde<OrderConfirmed> confirmedSerde = new SpecificAvroSerde<>();
        confirmedSerde.configure(serdeConfig, false);

        KStream<String, OrderConfirmed> confirmed =
                builder.stream("order.confirmed", Consumed.with(Serdes.String(), confirmedSerde));
        KStream<String, OrderCreated> created =
                builder.stream("order.created", Consumed.with(Serdes.String(), createdSerde));

        TimeWindowedKStream<String, OrderConfirmed> perMinute = confirmed
                .groupBy((orderId, order) -> "all", Grouped.with(Serdes.String(), confirmedSerde))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1)));

        perMinute
                .aggregate(
                        () -> 0L,
                        (key, order, total) -> total + order.getTotalCents(),
                        Materialized.<String, Long, WindowStore<Bytes, byte[]>>as(SALES_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.Long())
                                .withRetention(STORE_RETENTION))
                .toStream()
                .map((windowedKey, total) ->
                        KeyValue.pair(Instant.ofEpochMilli(windowedKey.window().start()).toString(), total))
                .to("analytics.sales-per-minute", Produced.with(Serdes.String(), Serdes.Long()));

        perMinute.count(
                Materialized.<String, Long, WindowStore<Bytes, byte[]>>as(ORDERS_STORE)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(Serdes.Long())
                        .withRetention(STORE_RETENTION));

        created
                .join(confirmed,
                        (c, f) -> f.getConfirmedAt() - c.getCreatedAt(),
                        JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(15)),
                        StreamJoined.with(Serdes.String(), createdSerde, confirmedSerde))
                .to("analytics.confirmation-latency", Produced.with(Serdes.String(), Serdes.Long()));

        return confirmed;
    }
}
