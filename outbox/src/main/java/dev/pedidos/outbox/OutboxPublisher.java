package dev.pedidos.outbox;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.specific.SpecificRecord;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Padrao Transactional Outbox.
 *
 * O servico nunca publica no Kafka direto: ele insere uma linha na tabela outbox na MESMA
 * transacao que altera o estado de negocio. O Debezium le o WAL do Postgres e publica a linha
 * no topico indicado. Assim nao existe "dual write": ou o estado e o evento existem, ou nenhum.
 *
 * O payload e gravado ja serializado no formato Confluent (magic byte + id do schema + Avro),
 * entao os consumidores usam o KafkaAvroDeserializer normalmente.
 */
@Component
public class OutboxPublisher {

    private static final String INSERT = """
            insert into outbox (id, aggregate_type, aggregate_id, type, topic, payload, traceparent)
            values (?, ?, ?, ?, ?, ?, ?)
            """;

    private final JdbcTemplate jdbc;
    private final ObjectProvider<Tracer> tracer;
    private final KafkaAvroSerializer serializer = new KafkaAvroSerializer();

    public OutboxPublisher(JdbcTemplate jdbc, ObjectProvider<Tracer> tracer,
                           @Value("${schema.registry.url}") String schemaRegistryUrl) {
        this.jdbc = jdbc;
        this.tracer = tracer;
        this.serializer.configure(Map.of("schema.registry.url", schemaRegistryUrl), false);
    }

    /**
     * MANDATORY: falha se chamado fora de uma transacao, o que quebraria a garantia do padrao.
     *
     * TEL-02: o span atual (requisicao HTTP ou consumo Kafka) e gravado na coluna traceparent.
     * O Debezium copia essa coluna para o header "traceparent" da mensagem, e o consumidor continua o trace.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void publish(String aggregateType, String aggregateId, String topic, SpecificRecord event) {
        byte[] payload = serializer.serialize(topic, event);
        jdbc.update(INSERT, UUID.randomUUID(), aggregateType, aggregateId,
                event.getSchema().getName(), topic, payload, currentTraceparent());
    }

    /** Formato W3C traceparent: 00-{trace-id}-{span-id}-{flags}. Null quando nao ha span ativo. */
    String currentTraceparent() {
        Tracer current = tracer.getIfAvailable();
        if (current == null || current.currentSpan() == null) {
            return null;
        }
        TraceContext ctx = current.currentSpan().context();
        String flags = Boolean.TRUE.equals(ctx.sampled()) ? "01" : "00";
        return "00-" + ctx.traceId() + "-" + ctx.spanId() + "-" + flags;
    }
}
