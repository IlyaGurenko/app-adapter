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
 * Компонент привязки стандартных метрик клиентов Apache Kafka к реестру Micrometer.
 * Используется как постпроцессор фабрик продюсеров и консьюмеров и освобождает ресурсы при завершении приложения.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class KafkaClientMetricsBinder {

    private final MeterRegistry meterRegistry;

    private final List<KafkaClientMetrics> binders = new CopyOnWriteArrayList<>();

    /**
     * Регистрирует метрики Kafka-продюсера и возвращает исходный экземпляр без изменений.
     */
    public <K, V> Producer<K, V> bindProducer(Producer<K, V> producer) {
        return bind(new KafkaClientMetrics(producer), producer);
    }

    /**
     * Регистрирует метрики Kafka-консьюмера и возвращает исходный экземпляр без изменений.
     */
    public <K, V> Consumer<K, V> bindConsumer(Consumer<K, V> consumer) {
        return bind(new KafkaClientMetrics(consumer), consumer);
    }

    /**
     * Привязывает набор метрик к реестру Micrometer и сохраняет биндер для последующего закрытия.
     */
    private <T> T bind(KafkaClientMetrics metrics, T client) {
        metrics.bindTo(meterRegistry);
        binders.add(metrics);

        log.info("Bound Kafka client metrics: client={}", client.getClass().getSimpleName());

        return client;
    }

    /**
     * Отвязывает и закрывает все зарегистрированные метрики клиентов Kafka при остановке контекста.
     */
    @PreDestroy
    public void close() {
        for (KafkaClientMetrics metrics : binders) {
            try {
                metrics.close();
            } catch (Exception e) {
                log.debug("Failed to close Kafka client metrics", e);
            }
        }

        binders.clear();
    }
}
