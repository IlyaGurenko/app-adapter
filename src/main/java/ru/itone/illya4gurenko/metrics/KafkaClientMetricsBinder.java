package ru.itone.illya4gurenko.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.kafka.KafkaClientMetrics;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.producer.Producer;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * привязывает метрики kafka-клиентов к micrometer.
 * <p>
 * используется как post-processor в {@link org.springframework.kafka.core.DefaultKafkaProducerFactory}
 * и {@link org.springframework.kafka.core.DefaultKafkaConsumerFactory}: каждый созданный
 * producer/consumer регистрирует стандартные метрики kafka (в том числе
 * {@code kafka.producer.buffer.available.bytes} и {@code kafka.producer.buffer.total.bytes}).
 * </p>
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class KafkaClientMetricsBinder {

    private final MeterRegistry meterRegistry;

    private final List<KafkaClientMetrics> binders = new CopyOnWriteArrayList<>();

    /**
     * регистрирует метрики продюсера и возвращает его без изменений.
     */
    public <K, V> Producer<K, V> bindProducer(Producer<K, V> producer) {
        return bind(new KafkaClientMetrics(producer), producer);
    }

    /**
     * регистрирует метрики консьюмера и возвращает его без изменений.
     */
    public <K, V> Consumer<K, V> bindConsumer(Consumer<K, V> consumer) {
        return bind(new KafkaClientMetrics(consumer), consumer);
    }

    /**
     * выполняет привязку метрик и запоминает binder для последующего закрытия.
     */
    private <T> T bind(KafkaClientMetrics metrics, T client) {
        metrics.bindTo(meterRegistry);
        binders.add(metrics);

        log.info("Kafka client metrics bound: {}", client.getClass().getSimpleName());

        return client;
    }

    /**
     * отвязывает метрики при остановке контекста, чтобы не оставлять «висящие» серии.
     */
    @PreDestroy
    public void close() {
        for (KafkaClientMetrics metrics : binders) {
            try {
                metrics.close();
            } catch (Exception e) {
                log.debug("Failed to close kafka client metrics", e);
            }
        }

        binders.clear();
    }
}
