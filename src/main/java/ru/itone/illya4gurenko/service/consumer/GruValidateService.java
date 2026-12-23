package ru.itone.illya4gurenko.service.consumer;

import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import ru.itone.illya4gurenko.dto.ConsumerEventDto;
import ru.itone.illya4gurenko.dto.ConsumerKafkaDto;
import ru.itone.illya4gurenko.dto.EventDataDto;
import ru.itone.illya4gurenko.dto.GruValidationResult;
import ru.itone.illya4gurenko.entity.GruRejectTab;
import ru.itone.illya4gurenko.entity.GruVistaTab;
import ru.itone.illya4gurenko.entity.enums.FocStatus;
import ru.itone.illya4gurenko.utils.AdapterEntityFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Сервис бизнес-валидации входящего ответа из Kafka без прямого обращения к БД.
 * Формирует списки сущностей для пакетного обновления и отбраковки записей.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class GruValidateService {

    private static final String REJECTS_METRIC = "itone_adapter_rejects_total";

    private final AdapterEntityFactory adapterEntityFactory;
    private final MeterRegistry meterRegistry;

    /**
     * Сопоставляет отправленные строки из БД с событиями ответа из Kafka и формирует списки обновления и отбраковки.
     */
    public GruValidationResult validate(ConsumerKafkaDto consumerDto, List<GruVistaTab> sentRows) {
        if (consumerDto == null || sentRows == null || sentRows.isEmpty()) {
            return GruValidationResult.empty();
        }

        String requestId = consumerDto.getRequestId();

        if ("ERROR".equalsIgnoreCase(consumerDto.getStatus()) || consumerDto.getEvents() == null) {
            log.warn("Received batch-level ERROR response: requestId={}", requestId);
            String errorReason = consumerDto.getError() != null
                    ? consumerDto.getError().getMessage()
                    : "Общая ошибка пачки";
            return rejectEntireBatch(sentRows, requestId, errorReason, "batch_error");
        }

        Map<Long, GruVistaTab> remainingSentRows = new HashMap<>(sentRows.size() * 2);
        for (GruVistaTab row : sentRows) {
            remainingSentRows.put(row.getId(), row);
        }

        List<GruVistaTab> toUpdate = new ArrayList<>(sentRows.size());
        List<GruRejectTab> toReject = new ArrayList<>();

        for (ConsumerEventDto event : consumerDto.getEvents()) {
            Long entityId = event.getEntityId();
            GruVistaTab row = remainingSentRows.remove(entityId);

            if (row == null) {
                log.warn("Unexpected or duplicate entityId in Kafka response: entityId={}, requestId={}",
                        entityId, requestId);
                continue;
            }

            toUpdate.add(buildUpdatedRow(row, event));

            if (!FocStatus.SUCCESS.equals(event.getStatus())) {
                toReject.add(adapterEntityFactory.createRejectTab(event, row, requestId, "Unknown error"));
            }
        }

        if (!remainingSentRows.isEmpty()) {
            log.error("Incomplete Kafka response, missing entityIds: requestId={}, missingIds={}",
                    requestId, remainingSentRows.keySet());
            return rejectEntireBatch(sentRows, requestId, "Not all rows returned in response", "missing_rows");
        }

        countRejects("event_error", toReject.size());

        return new GruValidationResult(toUpdate, toReject, false, null);
    }

    /**
     * Создает копию записи GruVistaTab с обновленными остатками и статусом без изменения исходной сущности.
     */
    private GruVistaTab buildUpdatedRow(GruVistaTab originalRow, ConsumerEventDto event) {
        if (FocStatus.SUCCESS.equals(event.getStatus())) {
            EventDataDto data = event.getData();
            return new GruVistaTab()
                    .setId(originalRow.getId())
                    .setOldTBal(data != null ? data.getOldTbal() : null)
                    .setNewTBal(data != null ? data.getNewTbal() : null)
                    .setFocStatus(FocStatus.SUCCESS);
        }

        return new GruVistaTab()
                .setId(originalRow.getId())
                .setOldTBal(originalRow.getOldTBal())
                .setNewTBal(originalRow.getNewTBal())
                .setFocStatus(FocStatus.ERROR);
    }

    /**
     * Формирует списки обновления и отбраковки для всей пачки отправленных записей с указанием причины ошибки.
     */
    private GruValidationResult rejectEntireBatch(List<GruVistaTab> sentRows, String requestId, String reason,
                                                  String reasonTag) {
        List<GruVistaTab> toUpdate = new ArrayList<>(sentRows.size());
        List<GruRejectTab> toReject = new ArrayList<>(sentRows.size());

        for (GruVistaTab row : sentRows) {
            toUpdate.add(new GruVistaTab()
                    .setId(row.getId())
                    .setOldTBal(row.getOldTBal())
                    .setNewTBal(row.getNewTBal())
                    .setFocStatus(FocStatus.ERROR));
            toReject.add(adapterEntityFactory.createRejectTab(row, requestId, reason));
        }

        countRejects(reasonTag, toReject.size());

        return new GruValidationResult(toUpdate, toReject, true, reason);
    }

    /**
     * Учитывает количество отбракованных записей в метрике с фиксированным тегом причины.
     */
    private void countRejects(String reason, int count) {
        if (count <= 0) {
            return;
        }

        meterRegistry.counter(REJECTS_METRIC, "reason", reason).increment(count);
    }
}
