package ru.itone.illya4gurenko.controller.dto;

import java.time.ZonedDateTime;

/**
 * DTO результата расчета задержки доставки сообщения через Kafka между app-adapter и app-changer.
 */
public record KafkaLatencyResponse(
        String direction,
        String status,
        String requestId,
        ZonedDateTime sentAt,
        ZonedDateTime receivedAt,
        Long latencyMs
) {
}
