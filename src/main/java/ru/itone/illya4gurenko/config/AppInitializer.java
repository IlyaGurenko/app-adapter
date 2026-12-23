package ru.itone.illya4gurenko.config;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.stereotype.Component;
import ru.itone.illya4gurenko.dao.AppAdapterConfigDao;
import ru.itone.illya4gurenko.entity.AppAdapterConfig;
import ru.itone.illya4gurenko.service.consumer.AppKafkaConsumer;
import ru.itone.illya4gurenko.service.consumer.GruConsumerService;
import ru.itone.illya4gurenko.worker.GruProducerWorker;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Компонент управления жизненным циклом адаптера, загружающий конфигурацию из БД и управляющий пулами воркеров.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class AppInitializer implements CommandLineRunner {

    private static final String SYSTEM_ID = "GRU";

    private final AppAdapterConfigDao configDao;
    private final ApplicationContext applicationContext;
    private final GruConsumerService gruConsumerService;

    @Value("${app-adapter.batch.timeout.worker.delay:10000}")
    private long delay;

    @Value("${app-adapter.producer.pool-size:1}")
    private int producerPoolSize;

    @Value("${app-adapter.consumer.pool-size:1}")
    private int consumerPoolSize;

    private final Object lifecycleMonitor = new Object();

    private final List<GruProducerWorker> producers = new ArrayList<>();
    private final List<AppKafkaConsumer> consumers = new ArrayList<>();

    private ExecutorService producerExecutor;

    private volatile boolean running = false;

    /**
     * Запускает рабочие потоки автоматически после старта контекста Spring Boot.
     */
    @Override
    public void run(String... args) {
        startWorkers();
    }

    /**
     * Загружает актуальную конфигурацию из APP_ADAPTER_CONFIG и запускает воркеры продюсеров и консьюмеров.
     */
    public void startWorkers() {
        synchronized (lifecycleMonitor) {
            startWorkersInternal();
        }
    }

    /**
     * Перезапускает все воркеры с повторной загрузкой конфигурации из БД.
     */
    public void restartWorkers() {
        synchronized (lifecycleMonitor) {
            log.info("Restarting app-adapter workers");

            stopWorkersInternal();
            startWorkersInternal();

            log.info(
                    "App-adapter workers restarted: producers={}, consumers={}",
                    producers.size(),
                    consumers.size()
            );
        }
    }

    /**
     * Останавливает рабочие потоки продюсеров и консьюмеров без остановки веб-сервиса.
     */
    public void stopWorkers() {
        synchronized (lifecycleMonitor) {
            stopWorkersInternal();
        }
    }

    /**
     * Выполняет загрузку конфигурации адаптера и инициализацию пулов воркеров.
     */
    private void startWorkersInternal() {
        if (running) {
            log.warn("Workers are already running");
            return;
        }

        log.info("Loading APP_ADAPTER_CONFIG: systemId={}", SYSTEM_ID);

        AppAdapterConfig config = configDao.getBySystemId(SYSTEM_ID);

        if (config == null) {
            throw new IllegalStateException(
                    "APP_ADAPTER_CONFIG for systemId='" + SYSTEM_ID + "' not found"
            );
        }

        log.info(
                "Loaded APP_ADAPTER_CONFIG: topicIn={}, statusIn={}, topicOut={}, statusOut={}",
                config.getTopicIn(),
                config.getStatusIn(),
                config.getTopicOut(),
                config.getStatusOut()
        );

        try {
            initProducers(config);
            initConsumers(config);

            running = !producers.isEmpty() || !consumers.isEmpty();

            log.info(
                    "Workers initialized: running={}, producers={}, consumers={}",
                    running,
                    producers.size(),
                    consumers.size()
            );

        } catch (Exception e) {
            log.error("Failed to start workers", e);

            stopWorkersInternal();

            throw new IllegalStateException(
                    "Failed to start app-adapter workers",
                    e
            );
        }
    }

    /**
     * Инициализирует и запускает пул потоков продюсеров для отправки батчей в Kafka.
     */
    private void initProducers(AppAdapterConfig config) {
        if (!Long.valueOf(1L).equals(config.getStatusOut())) {
            log.warn("Producer disabled by config: statusOut={}", config.getStatusOut());
            return;
        }

        if (config.getTopicOut() == null || config.getTopicOut().isBlank()) {
            log.warn("Producer topicOut is empty, skipping producer startup");
            return;
        }

        if (producerPoolSize <= 0) {
            log.warn("Producer pool size is non-positive, skipping producer startup: poolSize={}",
                    producerPoolSize);
            return;
        }

        log.info("Initializing producers: count={}, topic={}", producerPoolSize, config.getTopicOut());

        AtomicInteger threadCounter = new AtomicInteger();

        producerExecutor = Executors.newFixedThreadPool(
                producerPoolSize,
                runnable -> {
                    Thread thread = new Thread(runnable);

                    thread.setName(
                            "producer-worker-thread-" +
                                    threadCounter.incrementAndGet()
                    );

                    thread.setDaemon(true);

                    return thread;
                }
        );

        for (int i = 0; i < producerPoolSize; i++) {
            GruProducerWorker producer =
                    applicationContext.getBean(GruProducerWorker.class);

            producer.init(
                    config.getTopicOut(),
                    delay,
                    i + 1
            );

            producers.add(producer);
            producerExecutor.submit(producer);
        }
    }

    /**
     * Инициализирует и запускает контейнеры Kafka-консьюмеров для чтения ответов.
     */
    private void initConsumers(AppAdapterConfig config) {
        if (!Long.valueOf(1L).equals(config.getStatusIn())) {
            log.warn("Consumer disabled by config: statusIn={}", config.getStatusIn());
            return;
        }

        if (config.getTopicIn() == null || config.getTopicIn().isBlank()) {
            log.warn("Consumer topicIn is empty, skipping consumer startup");
            return;
        }

        if (consumerPoolSize <= 0) {
            log.warn("Consumer pool size is non-positive, skipping consumer startup: poolSize={}",
                    consumerPoolSize);
            return;
        }

        log.info("Initializing consumers: count={}, topic={}", consumerPoolSize, config.getTopicIn());

        for (int i = 0; i < consumerPoolSize; i++) {
            AppKafkaConsumer consumer =
                    applicationContext.getBean(AppKafkaConsumer.class);

            consumer.start(
                    config.getTopicIn(),
                    i + 1,
                    gruConsumerService
            );

            consumers.add(consumer);
        }
    }

    /**
     * Выполняет безопасную остановку всех запущенных воркеров и пула потоков продюсера.
     */
    private void stopWorkersInternal() {
        log.info("Stopping workers: producers={}, consumers={}", producers.size(), consumers.size());

        for (GruProducerWorker producer : producers) {
            try {
                producer.stop();
            } catch (Exception e) {
                log.error("Failed to stop producer", e);
            }
        }

        if (producerExecutor != null) {
            producerExecutor.shutdownNow();

            try {
                if (!producerExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                    log.warn("Producer executor did not terminate within timeout");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Interrupted while waiting for producer executor shutdown", e);
            }

            producerExecutor = null;
        }

        for (AppKafkaConsumer consumer : consumers) {
            try {
                consumer.stop();
            } catch (Exception e) {
                log.error("Failed to stop consumer", e);
            }
        }

        producers.clear();
        consumers.clear();

        running = false;

        log.info("All app-adapter workers stopped");
    }

    /**
     * Возвращает признак активности сервисов отправки и чтения сообщений.
     */
    public boolean conscientiousRunningCheck() {
        return running;
    }

    /**
     * Возвращает признак запущенного состояния воркеров адаптера.
     */
    public boolean isRunning() {
        return running;
    }

    /**
     * Возвращает количество активных воркеров продюсера.
     */
    public int getProducerCount() {
        synchronized (lifecycleMonitor) {
            return producers.size();
        }
    }

    /**
     * Возвращает количество активных воркеров консьюмера.
     */
    public int getConsumerCount() {
        synchronized (lifecycleMonitor) {
            return consumers.size();
        }
    }

    /**
     * Корректно останавливает воркеры при завершении контекста Spring.
     */
    @PreDestroy
    public void shutdown() {
        synchronized (lifecycleMonitor) {
            log.info("AppInitializer shutdown invoked");
            stopWorkersInternal();
        }
    }
}
