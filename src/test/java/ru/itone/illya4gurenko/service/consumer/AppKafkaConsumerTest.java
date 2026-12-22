package ru.itone.illya4gurenko.service.consumer;

import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.kafka.core.ConsumerFactory;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class AppKafkaConsumerTest {

    @SuppressWarnings("unchecked")
    private final ConsumerFactory<String, String> consumerFactory = Mockito.mock(ConsumerFactory.class);
    private final AppKafkaConsumer consumer = new AppKafkaConsumer(
            consumerFactory, Tracer.NOOP, Propagator.NOOP);

    @Test
    @DisplayName("остановка незапущенного kafka консьюмера")
    void testStopWhenNotStarted() {
        assertDoesNotThrow(consumer::stop);
    }
}
