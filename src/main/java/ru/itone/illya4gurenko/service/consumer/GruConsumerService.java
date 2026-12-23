package ru.itone.illya4gurenko.service.consumer;

import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import ru.itone.illya4gurenko.dao.AppAdapterTransDao;
import ru.itone.illya4gurenko.dao.GruRejectDao;
import ru.itone.illya4gurenko.dao.GruVistaDao;
import ru.itone.illya4gurenko.dto.ConsumerKafkaDto;
import ru.itone.illya4gurenko.dto.GruValidationResult;
import ru.itone.illya4gurenko.entity.AppAdapterTrans;
import ru.itone.illya4gurenko.entity.GruVistaTab;
import ru.itone.illya4gurenko.entity.enums.FocStatus;
import ru.itone.illya4gurenko.utils.MapperUtils;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

/**
 * Основной сервис обработки входящих ответов из Kafka: десериализация, проверка идемпотентности,
 * валидация результатов и пакетное сохранение изменений в БД.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class GruConsumerService implements MessageConsumer {

    private static final String RESPONSES_METRIC = "itone_adapter_responses_total";
    private static final String RESPONSE_DURATION_METRIC = "itone_adapter_response_duration_seconds";

    @Value("${app-adapter.pc.number}")
    private Long numberPC;

    private final MapperUtils mapperUtils;
    private final AppAdapterTransDao transDao;
    private final GruVistaDao gruVistaDao;
    private final GruRejectDao gruRejectDao;
    private final TransactionTemplate transactionTemplate;
    private final GruValidateService gruValidateService;
    private final ConsumerStatusService consumerStatusService;
    private final MeterRegistry meterRegistry;

    /**
     * Выполняет полный цикл обработки одного входящего JSON-ответа из Kafka.
     */
    @Override
    public void consume(String json) {

        log.debug("Received Kafka response payload: {}", json);

        ConsumerKafkaDto consumerDto = mapperUtils.tryMappingToConsumerKafkaDto(json);

        if (consumerDto == null) {
            log.error("Failed to parse ConsumerKafkaDto from Kafka message");
            countResponse("invalid");
            return;
        }

        String requestId = consumerDto.getRequestId();

        if (requestId == null || requestId.isBlank()) {
            log.error("Kafka response is missing requestId");
            countResponse("invalid");
            return;
        }

        AppAdapterTrans trans = transDao.findByRequestId(requestId);

        if (trans == null) {
            log.warn("Transaction not found in APP_ADAPTER_TRANS, validating GRU_VISTA_TAB directly: requestId={}",
                    requestId);
            try {
                validateAndPersist(consumerDto);
                log.info("Processed orphaned Kafka response: requestId={}", requestId);
                countResponse("success");
            } catch (Exception e) {
                log.error("Failed to process orphaned Kafka response: requestId={}", requestId, e);
                countResponse("error");
            }
            return;
        }

        if (trans.getStatus() == FocStatus.SUCCESS || trans.getStatus() == FocStatus.ERROR) {
            log.warn("Skipped duplicate Kafka response: requestId={}, status={}", requestId, trans.getStatus());
            countResponse("duplicate");
            return;
        }

        recordResponseDuration(trans);

        log.info("Started processing Kafka response: requestId={}, previousStatus={}", requestId, trans.getStatus());

        consumerStatusService.startProcessing(trans, json, numberPC);

        try {
            long begin = System.currentTimeMillis();
            GruValidationResult result = validateAndPersist(consumerDto);
            long validateDurationMs = System.currentTimeMillis() - begin;
            log.debug("Validated and persisted consumer batch: requestId={}, durationMs={}",
                    requestId, validateDurationMs);

            if ("ERROR".equalsIgnoreCase(consumerDto.getStatus()) || result.batchFailed()) {
                String errorDesc = result.errorReason() != null ? result.errorReason() : "batch error processed";
                consumerStatusService.updateFinalStatus(trans, FocStatus.ERROR, null, errorDesc);
                countResponse("business_error");
            } else {
                long statusUpdateStart = System.currentTimeMillis();
                consumerStatusService.updateFinalStatus(trans, FocStatus.SUCCESS, "0", "SUCCESS");
                countResponse("success");
                long statusUpdateDurationMs = System.currentTimeMillis() - statusUpdateStart;
                log.debug("Updated final transaction status to SUCCESS: requestId={}, durationMs={}",
                        requestId, statusUpdateDurationMs);
            }

            log.info("Finished processing Kafka response: requestId={}, finalStatus={}, durationMs={}",
                    requestId, trans.getStatus(), validateDurationMs);

        } catch (Exception e) {
            log.error("Technical error while processing Kafka response: requestId={}", requestId, e);

            String errorMsg = e.getMessage() != null ? e.getMessage() : "technical error";
            consumerStatusService.updateFinalStatus(trans, FocStatus.ERROR, "500", "consumer failed: " + errorMsg);
            countResponse("error");

            throw new IllegalStateException("consumer processing failed for requestId=" + requestId, e);
        }
    }

    /**
     * Загружает отправленные строки из БД, запускает их валидацию и атомарно сохраняет изменения пакетными JDBC-запросами.
     */
    private GruValidationResult validateAndPersist(ConsumerKafkaDto consumerDto) {
        String requestId = consumerDto.getRequestId();

        long t0 = System.currentTimeMillis();
        List<GruVistaTab> sentRows = gruVistaDao.findBySvfeLoadId(requestId);
        long findDurationMs = System.currentTimeMillis() - t0;

        if (sentRows == null || sentRows.isEmpty()) {
            log.error("No records found in GRU_VISTA_TAB: requestId={}", requestId);
            return GruValidationResult.empty();
        }

        GruValidationResult result = gruValidateService.validate(consumerDto, sentRows);

        long t1 = System.currentTimeMillis();
        if (!result.rowsToUpdate().isEmpty() || !result.rowsToReject().isEmpty()) {
            transactionTemplate.executeWithoutResult(status -> {
                gruVistaDao.finalUpdateGru(result.rowsToUpdate());
                if (!result.rowsToReject().isEmpty()) {
                    gruRejectDao.saveBatch(result.rowsToReject());
                }
            });
        }
        long persistDurationMs = System.currentTimeMillis() - t1;

        log.info("Persisted consumer batch: requestId={}, rowsUpdated={}, rowsRejected={}, findMs={}, persistMs={}",
                requestId, result.rowsToUpdate().size(), result.rowsToReject().size(),
                findDurationMs, persistDurationMs);
        return result;
    }

    /**
     * Увеличивает счетчик обработанных ответов из Kafka по типу результата.
     */
    private void countResponse(String result) {
        meterRegistry.counter(RESPONSES_METRIC, "result", result).increment();
    }

    /**
     * Фиксирует время обработки от создания транзакции запроса до получения ответа из Kafka.
     */
    private void recordResponseDuration(AppAdapterTrans trans) {
        if (trans.getInsTs() == null) {
            return;
        }

        long millis = Duration.between(trans.getInsTs(), LocalDateTime.now()).toMillis();
        if (millis < 0) {
            return;
        }

        meterRegistry.timer(RESPONSE_DURATION_METRIC).record(Duration.ofMillis(millis));
    }
}
