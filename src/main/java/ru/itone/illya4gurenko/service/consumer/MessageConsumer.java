package ru.itone.illya4gurenko.service.consumer;

/**
 * Функциональный интерфейс обработчика входящих строковых сообщений из Kafka.
 */
@FunctionalInterface
public interface MessageConsumer {

    /**
     * Обрабатывает полученную строку сообщения из Kafka.
     */
    void consume(String message);
}
