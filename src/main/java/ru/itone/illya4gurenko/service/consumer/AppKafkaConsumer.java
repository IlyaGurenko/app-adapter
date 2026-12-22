package ru.itone.illya4gurenko.service.consumer;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.springframework.context.annotation.Scope;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * универсальный прототип-компонент контейнера kafka-консьюмера с ручным подтверждением смещений (MANUAL_IMMEDIATE).
 */
@Component
@Scope("prototype")
@RequiredArgsConstructor
@Slf4j
public class AppKafkaConsumer {

    private static final Propagator.Getter<Headers> KAFKA_HEADER_GETTER = (carrier, key) -> {
        if (carrier == null) {
            return null;
        }
        Header header = carrier.lastHeader(key);
        return header == null || header.value() == null
                ? null
                : new String(header.value(), StandardCharsets.UTF_8);
    };

    private final ConsumerFactory<String, String> consumerFactory;
    private final Tracer tracer;
    private final Propagator propagator;
    private KafkaMessageListenerContainer<String, String> container;
    private int consumerId;

    /**
     * выполняет запуск слушателя для переданного топика и связывает его с целевым обработчиком.
     */
    public void start(
            String topicIn,
            int consumerId,
            MessageConsumer messageConsumer
    ) {
        this.consumerId = consumerId;

        log.info("starting consumer [{}] for topic: {}", consumerId, topicIn);

        ContainerProperties properties = new ContainerProperties(topicIn);
        properties.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        properties.setSyncCommits(true);

        properties.setMessageListener(
                (AcknowledgingMessageListener<String, String>) (record, acknowledgment) -> {
                    Span span = propagator.extract(record.headers(), KAFKA_HEADER_GETTER)
                            .name("kafka consume " + record.topic())
                            .kind(Span.Kind.CONSUMER)
                            .tag("messaging.system", "kafka")
                            .tag("messaging.destination.name", record.topic())
                            .tag("messaging.kafka.partition", (long) record.partition())
                            .tag("messaging.kafka.offset", record.offset())
                            .start();

                    try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
                        log.info("consumer [{}] got message: topic={}, partition={}, offset={}, key={}",
                                consumerId, record.topic(), record.partition(), record.offset(), record.key());
                        try {
                            messageConsumer.consume(record.value());

                            acknowledgment.acknowledge();
                            log.info("consumer [{}] successfully processed and acknowledged. partition={}, offset={}",
                                    consumerId, record.partition(), record.offset());

                        } catch (RuntimeException e) {
                            span.error(e);
                            log.error("consumer [{}] failed processing message. partition={}, offset={}",
                                    consumerId, record.partition(), record.offset(), e);
                            throw e;
                        }
                    } finally {
                        span.end();
                    }
                }
        );

        container = new KafkaMessageListenerContainer<>(consumerFactory, properties);
        container.setBeanName("kafka-listener-" + topicIn + "-" + consumerId);
        container.start();

        log.info("consumer [{}] container started successfully for topic: {}", consumerId, topicIn);
    }

    /**
     * останавливает работу контейнера слушателя kafka.
     */
    public void stop() {
        if (container != null) {
            log.info("stopping Consumer [{}]...", consumerId);
            container.stop();
            log.info("consumer [{}] stopped", consumerId);
        }
    }
}