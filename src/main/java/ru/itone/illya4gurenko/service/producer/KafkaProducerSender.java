package ru.itone.illya4gurenko.service.producer;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * низкоуровневый компонент для синхронной отправки строковых сообщений в kafka с логированием смещения.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class KafkaProducerSender {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final Tracer tracer;
    private final Propagator propagator;

    /**
     * отправляет сообщение в указанный топик kafka и ожидает подтверждения доставки.
     * В Kafka-заголовки пробрасывается W3C traceparent для сквозного трейсинга.
     */
    public void send(String topic, String key, String payload) {
        Span span = tracer.spanBuilder()
                .name("kafka send " + topic)
                .kind(Span.Kind.PRODUCER)
                .tag("messaging.system", "kafka")
                .tag("messaging.destination.name", topic)
                .start();

        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, payload);
            propagator.inject(span.context(), record.headers(), (headers, headerName, headerValue) ->
                    headers.add(headerName, headerValue.getBytes(StandardCharsets.UTF_8)));

            SendResult<String, String> res = kafkaTemplate.send(record)
                    .get(5, java.util.concurrent.TimeUnit.SECONDS);
            span.tag("messaging.kafka.partition", (long) res.getRecordMetadata().partition());
            span.tag("messaging.kafka.offset", res.getRecordMetadata().offset());
            log.info("Success produce in kafka topic: {}, partition: {}, offset: {}",
                    topic, res.getRecordMetadata().partition(), res.getRecordMetadata().offset());
        } catch (InterruptedException e) {
            span.error(e);
            Thread.currentThread().interrupt();
            throw new RuntimeException("Kafka thread interrupted", e);
        } catch (Exception e) {
            span.error(e);
            log.error("Error sending to topic {}", topic, e);
            throw new RuntimeException(e.getMessage(), e);
        } finally {
            span.end();
        }
    }
}