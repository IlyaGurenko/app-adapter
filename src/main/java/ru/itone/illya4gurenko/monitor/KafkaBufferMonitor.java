package ru.itone.illya4gurenko.monitor;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * сервис периодического мониторинга заполненности буфера kafka producer через micrometer.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaBufferMonitor {

    private static final String AVAILABLE_BYTES_METRIC = "kafka.producer.buffer.available.bytes";
    private static final String TOTAL_BYTES_METRIC = "kafka.producer.buffer.total.bytes";

    private final MeterRegistry meterRegistry;

    /**
     * проверяет размер доступного буфера продюсера кафки и предупреждает при переполнении > 80%.
     * <p>
     * метрики регистрируются {@link ru.itone.illya4gurenko.metrics.KafkaClientMetricsBinder}
     * при создании producer; до первого подключения к kafka gauge'ей ещё нет — это нормально.
     * </p>
     */
    @Scheduled(fixedRate = 30000)
    public void monitorProducerBuffer() {
        Gauge availableGauge = meterRegistry.find(AVAILABLE_BYTES_METRIC).gauge();
        Gauge totalGauge = meterRegistry.find(TOTAL_BYTES_METRIC).gauge();

        if (availableGauge == null || totalGauge == null) {
            log.debug("Kafka producer buffer metrics are not registered yet");
            return;
        }

        double availableBytes = availableGauge.value();
        double totalBytes = totalGauge.value();

        if (totalBytes <= 0) {
            log.debug("Kafka producer buffer size is not reported yet");
            return;
        }

        double usedBytes = totalBytes - availableBytes;
        double usedPercentage = (usedBytes / totalBytes) * 100;

        double usedMb = usedBytes / (1024 * 1024);
        double totalMb = totalBytes / (1024 * 1024);

        if (usedPercentage > 80.0) {
            log.warn("kafka buffer warning: Used {} MB of {} MB ({}%)",
                    String.format("%.2f", usedMb),
                    String.format("%.2f", totalMb),
                    String.format("%.2f", usedPercentage));
        } else {
            log.info("kafka producer buffer: {} MB / {} MB used ({}%)",
                    String.format("%.2f", usedMb),
                    String.format("%.2f", totalMb),
                    String.format("%.1f", usedPercentage));
        }
    }
}
