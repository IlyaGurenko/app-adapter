package ru.itone.illya4gurenko.service.producer;

import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.itone.illya4gurenko.dao.GruVistaDao;
import ru.itone.illya4gurenko.dto.ProducerEventDto;
import ru.itone.illya4gurenko.dto.ProducerKafkaDto;
import ru.itone.illya4gurenko.entity.AppAdapterTrans;
import ru.itone.illya4gurenko.entity.enums.FocStatus;
import ru.itone.illya4gurenko.utils.AdapterEntityFactory;
import ru.itone.illya4gurenko.utils.MapperUtils;

import java.util.List;

/**
 * Основной сервис отправки пакетов в Kafka: вычитывает батч записей, сериализует подпачки,
 * регистрирует транзакции и выполняет отправку в исходящий топик.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class GruProducerService {

    private static final String REQUESTS_METRIC = "itone_adapter_requests_total";

    @Value("${app-adapter.batch.fetch-size:10000}")
    private int fetchSize;

    @Value("${app-adapter.batch.size:100}")
    private int batchSize;

    @Value("${app-adapter.pc.number}")
    private Long nodeId;

    private final GruBatchingService batchingService;
    private final MapperUtils mapperUtils;
    private final AdapterEntityFactory adapterEntityFactory;
    private final KafkaProducerSender kafkaProducerSender;
    private final ProducerStatusService producerStatusService;
    private final GruVistaDao gruVistaDao;
    private final MeterRegistry meterRegistry;

    /**
     * Выполняет один цикл выборки записей, формирования подпачек, регистрации транзакций и отправки их в Kafka.
     */
    public boolean produce(String topicOut) {
        long begin = System.currentTimeMillis();
        List<ProducerKafkaDto> dtos = batchingService.batchAndUpdate(fetchSize, batchSize);
        long fetchDurationMs = System.currentTimeMillis() - begin;

        if (dtos == null || dtos.isEmpty()) {
            return false;
        }

        int totalRows = dtos.stream().mapToInt(d -> d.getEvents() != null ? d.getEvents().size() : 0).sum();
        log.info("Fetched batch from DB: totalRows={}, subBatches={}, durationMs={}",
                totalRows, dtos.size(), fetchDurationMs);

        boolean hasSuccess = false;

        for (ProducerKafkaDto curDto : dtos) {
            if (curDto == null || curDto.getEvents() == null || curDto.getEvents().isEmpty()) {
                continue;
            }

            String json = mapperUtils.tryMappingToStr(curDto);

            if (json == null || json.isEmpty()) {
                log.error("Failed to serialize producer message: requestId={}", curDto.getRequestId());
                countRequest("serialization_error");
                continue;
            }

            AppAdapterTrans trans = adapterEntityFactory.createTrans(curDto);

            try {
                producerStatusService.saveInitialTrans(trans);

                kafkaProducerSender.send(
                        topicOut,
                        curDto.getRequestId(),
                        json
                );
                producerStatusService.saveSuccessLog(trans, json, nodeId);

                log.info("Sent batch to Kafka: requestId={}, topic={}, status={}",
                        curDto.getRequestId(), topicOut, trans.getStatus());

                hasSuccess = true;
                countRequest("success");

            } catch (Exception e) {
                log.error("Failed to send batch to Kafka: requestId={}, topic={}", curDto.getRequestId(), topicOut, e);

                String errorMsg = e.getMessage() != null ? e.getMessage() : "kafka producer error";
                try {
                    producerStatusService.markAsError(trans, errorMsg);
                } catch (Exception ex) {
                    log.error("Failed to mark transaction as ERROR: requestId={}", curDto.getRequestId(), ex);
                }

                try {
                    List<Long> failedIds = curDto.getEvents().stream()
                            .map(ProducerEventDto::getId)
                            .toList();
                    gruVistaDao.updateBatchStatusAndSvfeLoadId(failedIds, FocStatus.WAIT, "None");
                    log.warn("Reset failed batch rows back to WAIT: count={}, requestId={}",
                            failedIds.size(), curDto.getRequestId());
                } catch (Exception ex) {
                    log.error("Failed to reset rows back to WAIT: requestId={}", curDto.getRequestId(), ex);
                }

                countRequest("error");
            }
        }

        return hasSuccess;
    }

    /**
     * Увеличивает счетчик результатов отправки запросов в Kafka по типу исхода.
     */
    private void countRequest(String result) {
        meterRegistry.counter(REQUESTS_METRIC, "result", result).increment();
    }
}
