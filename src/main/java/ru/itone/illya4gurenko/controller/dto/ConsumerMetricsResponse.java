package ru.itone.illya4gurenko.controller.dto;

import java.time.LocalDateTime;

/**
 * DTO с агрегированными метриками скорости и времени обработки транзакций консьюмером.
 */
public record ConsumerMetricsResponse(
        long totalCompleted,
        LocalDateTime firstStartTime,
        LocalDateTime lastFinishTime,
        double totalDurationSeconds,
        String formattedDuration,
        double avgDurationSeconds,
        double maxDurationSeconds,
        double batchesPerSecond,
        long estimatedRowsProcessed
) {
}
