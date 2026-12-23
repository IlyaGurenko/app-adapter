package ru.itone.illya4gurenko.dto;

import ru.itone.illya4gurenko.entity.GruRejectTab;
import ru.itone.illya4gurenko.entity.GruVistaTab;

import java.util.Collections;
import java.util.List;

/**
 * Результат валидации ответа Kafka, содержащий списки записей для обновления и отбраковки в БД.
 */
public record GruValidationResult(
        List<GruVistaTab> rowsToUpdate,
        List<GruRejectTab> rowsToReject,
        boolean batchFailed,
        String errorReason
) {

    /**
     * Возвращает пустой результат валидации без изменений в БД.
     */
    public static GruValidationResult empty() {
        return new GruValidationResult(Collections.emptyList(), Collections.emptyList(), false, null);
    }
}
