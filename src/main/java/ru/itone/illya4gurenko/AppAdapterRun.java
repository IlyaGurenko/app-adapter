package ru.itone.illya4gurenko;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.scheduling.annotation.EnableScheduling;
import ru.itone.illya4gurenko.config.AppInitializer;

/**
 * Главный класс приложения app-adapter, запускающий контекст Spring Boot и регистрирующий хук завершения JVM.
 */
@SpringBootApplication
@EnableScheduling
@Slf4j
public class AppAdapterRun {

    /**
     * Запускает Spring Boot приложение и регистрирует shutdown hook для остановки воркеров.
     */
    public static void main(String[] args) {

        ConfigurableApplicationContext context =
                SpringApplication.run(AppAdapterRun.class, args);

        AppInitializer appInitializer =
                context.getBean(AppInitializer.class);

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    log.info("Shutdown hook started");

                    try {
                        appInitializer.stopWorkers();
                        log.info("Producer and consumer workers stopped");
                    } catch (Exception e) {
                        log.error("Error during shutdown hook execution", e);
                    }

                    log.info("Shutdown hook finished");
                }, "app-adapter-shutdown-hook")
        );

        log.info("Shutdown hook registered");
    }
}
