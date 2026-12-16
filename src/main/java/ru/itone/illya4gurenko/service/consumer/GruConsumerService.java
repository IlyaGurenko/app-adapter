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
 * основной сервис обработки входящих сообщений из kafka: десериализация, проверка идемпотентности,
 * вызов валидации и пакетное сохранение результатов в бд.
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
     * выполняет бизнес-обработку одного полученного json-ответа от kafka.
     */
    @Override
    public void consume(String json) {

        log.debug("consume json:\n{}", json);

        ConsumerKafkaDto consumerDto = mapperUtils.tryMappingToConsumerKafkaDto(json);

        if (consumerDto == null) {
            log.error("failed to parse ConsumerKafkaDto from Kafka message");
            countResponse("invalid");
            return;
        }

        String requestId = consumerDto.getRequestId();

        if (requestId == null || requestId.isBlank()) {
            log.error("kafka response does not contain requestId");
            countResponse("invalid");
            return;
        }

        AppAdapterTrans trans = transDao.findByRequestId(requestId);

        if (trans == null) {
            log.warn("trans with requestId='{}' not found in APP_ADAPTER_TRANS. Validating GRU_VISTA_TAB directly...", requestId);
            try {
                validateAndPersist(consumerDto);
                log.info("consumer successfully processed orphaned response for requestId={}", requestId);
                countResponse("success");
            } catch (Exception e) {
                log.error("failed to process orphaned response for requestId={}", requestId, e);
                countResponse("error");
            }
            return;
        }

        // проверка идемпотентности во избежание повторной обработки дубликатов из kafka
        if (trans.getStatus() == FocStatus.SUCCESS || trans.getStatus() == FocStatus.ERROR) {
            log.warn("message with requestId='{}' already processed with status={}. Skipping duplicate.", requestId, trans.getStatus());
            countResponse("duplicate");
            return;
        }

        recordResponseDuration(trans);

        log.info("consumer starts processing requestId={}, previousStatus={}", requestId, trans.getStatus());

        consumerStatusService.startProcessing(trans, json, numberPC);

        try {
            long begin = System.currentTimeMillis();
            GruValidationResult result = validateAndPersist(consumerDto);
            long endValidateIDs = System.currentTimeMillis() - begin;
            log.info("Validate data in consumer: {}", endValidateIDs);

            if ("ERROR".equalsIgnoreCase(consumerDto.getStatus()) || result.batchFailed()) {
                String errorDesc = result.errorReason() != null ? result.errorReason() : "batch error processed";
                consumerStatusService.updateFinalStatus(trans, FocStatus.ERROR, null, errorDesc);
                countResponse("business_error");
            } else {
                long begin1 = System.currentTimeMillis();
                consumerStatusService.updateFinalStatus(trans, FocStatus.SUCCESS, "0", "SUCCESS");
                countResponse("success");
                long endUpdateStatusSuccess = System.currentTimeMillis() - begin1;
                log.info("final operation success: {}", endUpdateStatusSuccess);
            }

            log.info("consumer finished requestId={}, finalStatus={} with time: {}", requestId, trans.getStatus(), endValidateIDs);

        } catch (Exception e) {
            log.error("technical error processing requestId={}", requestId, e);

            String errorMsg = e.getMessage() != null ? e.getMessage() : "technical error";
            consumerStatusService.updateFinalStatus(trans, FocStatus.ERROR, "500", "consumer failed: " + errorMsg);
            countResponse("error");

            throw new IllegalStateException("consumer processing failed for requestId=" + requestId, e);
        }
    }

    /**
     * вычитывает отправленные строки из бд, запускает чистую валидацию
     * и атомарно сохраняет все изменения в GRU_VISTA_TAB и GRU_REJECT_TAB пакетным JDBC-запросом
     */
    private GruValidationResult validateAndPersist(ConsumerKafkaDto consumerDto) {
        String requestId = consumerDto.getRequestId();

        long t0 = System.currentTimeMillis();
        List<GruVistaTab> sentRows = gruVistaDao.findBySvfeLoadId(requestId);
        long tFind = System.currentTimeMillis() - t0;

        if (sentRows == null || sentRows.isEmpty()) {
            log.error("No records found in GRU_VISTA_TAB for SVFE_LOAD_ID={}", requestId);
            return GruValidationResult.empty();
        }

        GruValidationResult result = gruValidateService.validate(consumerDto, sentRows);

        long t1 = System.currentTimeMillis();
        if (!result.rowsToUpdate().isEmpty() || !result.rowsToReject().isEmpty()) {
            //обновление батчем
            transactionTemplate.executeWithoutResult(status -> {
                gruVistaDao.finalUpdateGru(result.rowsToUpdate());
                if (!result.rowsToReject().isEmpty()) {
                    gruRejectDao.saveBatch(result.rowsToReject());
                }
            });
        }
        long tUpdates = System.currentTimeMillis() - t1;

        log.info("TIMING requestId={}: findBySvfeLoadId={} ms, batchPersist={} ms", requestId, tFind, tUpdates);
        return result;
    }

    /**
     * учитывает результат обработки ответа из kafka ({@code success}, {@code business_error},
     * {@code error}, {@code invalid}, {@code duplicate}).
     */
    private void countResponse(String result) {
        meterRegistry.counter(RESPONSES_METRIC, "result", result).increment();
    }

    /**
     * фиксирует e2e-задержку от создания транзакции запроса до получения ответа из kafka.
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
