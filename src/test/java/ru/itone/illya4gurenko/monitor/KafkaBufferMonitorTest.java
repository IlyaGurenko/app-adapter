package ru.itone.illya4gurenko.monitor;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatCode;

class KafkaBufferMonitorTest {

    /**
     * до первого подключения к kafka gauge'ей нет — монитор не должен падать.
     */
    @Test
    void shouldNotFailWhenKafkaMetricsAreNotRegistered() {
        KafkaBufferMonitor monitor = new KafkaBufferMonitor(new SimpleMeterRegistry());

        assertThatCode(monitor::monitorProducerBuffer).doesNotThrowAnyException();
    }

    /**
     * нулевой общий размер буфера не должен приводить к делению на ноль.
     */
    @Test
    void shouldHandleZeroTotalBufferSize() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        registry.gauge("kafka.producer.buffer.available.bytes", 1.0);
        registry.gauge("kafka.producer.buffer.total.bytes", 0.0);

        KafkaBufferMonitor monitor = new KafkaBufferMonitor(registry);

        assertThatCode(monitor::monitorProducerBuffer).doesNotThrowAnyException();
    }

    /**
     * при зарегистрированных метриках расчёт заполненности выполняется без ошибок.
     */
    @Test
    void shouldCalculateUsageWhenMetricsAreRegistered() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        registry.gauge("kafka.producer.buffer.available.bytes", 32.0);
        registry.gauge("kafka.producer.buffer.total.bytes", 64.0);

        KafkaBufferMonitor monitor = new KafkaBufferMonitor(registry);

        assertThatCode(monitor::monitorProducerBuffer).doesNotThrowAnyException();
    }
}
