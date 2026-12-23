package ru.itone.illya4gurenko.worker;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;
import ru.itone.illya4gurenko.service.producer.GruProducerService;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Фоновый рабочий поток, выполняющий непрерывный цикл выгрузки записей из БД и отправки их в Kafka.
 */
@Component
@Scope("prototype")
@RequiredArgsConstructor
@Slf4j
public class GruProducerWorker implements Runnable {

    private final GruProducerService gruProducerService;

    private final AtomicBoolean isActive = new AtomicBoolean(true);

    private String topicOut;
    private long delay;
    private int producerId;

    /**
     * Инициализирует воркер целевым топиком, интервалом паузы и порядковым номером.
     */
    public void init(String topicOut, long delay, int producerId) {
        this.topicOut = topicOut;
        this.delay = delay;
        this.producerId = producerId;
    }

    /**
     * Выполняет цикл опроса БД и отправки сообщений в Kafka с паузой при отсутствии данных или сбое.
     */
    @Override
    public void run() {
        log.info("Producer worker started: producerId={}, topic={}", producerId, topicOut);

        while (isActive.get()) {
            try {
                boolean hasProcessedData = gruProducerService.produce(topicOut);

                if (!hasProcessedData) {
                    log.debug("Producer worker idle, sleeping: producerId={}, delayMs={}", producerId, delay);
                    Thread.sleep(delay);
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.info("Producer worker interrupted: producerId={}", producerId);
                break;

            } catch (Exception e) {
                log.error("Producer worker encountered technical error: producerId={}, topic={}",
                        producerId, topicOut, e);

                try {
                    Thread.sleep(delay);
                } catch (InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                    log.info("Producer worker interrupted during backoff: producerId={}", producerId);
                    break;
                }
            }
        }

        log.info("Producer worker stopped: producerId={}", producerId);
    }

    /**
     * Выставляет флаг остановки для корректного завершения рабочего цикла потока.
     */
    public void stop() {
        log.info("Stopping producer worker: producerId={}", producerId);
        isActive.set(false);
    }
}
