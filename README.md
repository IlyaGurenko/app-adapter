# app-adapter

Интеграционный шлюз между Oracle и Apache Kafka в составе `itone-pipeline`. Вычитывает ожидающие проводки из `GRU.GRU_VISTA_TAB`, отправляет батчи запросов баланса в Kafka (`gru.balance.request`), принимает ответы от `app-changer` (`gru.balance.response`), обновляет остатки в `GRU.GRU_VISTA_TAB` и записывает отбракованные строки в `GRU.GRU_REJECT_TAB`.

## Стек

| Компонент | Технология |
|---|---|
| Язык и сборка | Java 21, Gradle 9.0.0 |
| Фреймворк | Spring Boot 3.3.5 (`web`, `validation`, `actuator`) |
| БД и миграции | Oracle Database (`ojdbc11`), MyBatis 3.0.4, Liquibase |
| Брокер сообщений | Apache Kafka (`spring-kafka`) |
| Метрики и трейсинг | Micrometer + Prometheus, OpenTelemetry OTLP HTTP |
| Логирование | Logback (`src/main/resources/file-logback.xml`) |

## Архитектура и логика работы

При старте `AppInitializer` (`CommandLineRunner`) загружает запись `SYSTEMID = 'GRU'` из `ACC_APP_ADAPTER.APP_ADAPTER_CONFIG` и, в зависимости от флагов `STATUS_OUT` и `STATUS_IN`, запускает пулы воркеров продюсера и контейнеров консьюмера. При остановке контекста и через shutdown hook в `AppAdapterRun` воркеры корректно останавливаются.

Основные пакеты (`ru.itone.illya4gurenko`):

- `config` — `AppInitializer` (жизненный цикл воркеров), `KafkaConfig` (фабрика продюсеров с `acks=all`, `enable.idempotence=true`, буфером 64 МБ; фабрика консьюмеров с `enable.auto.commit=false`, `auto.offset.reset=earliest` и `ErrorHandlingDeserializer`), `ConfigServerEnvironmentPostProcessor`.
- `worker` — `GruProducerWorker` (прототип-воркер, пул размером `app-adapter.producer.pool-size`).
- `service.producer` — `GruBatchingService` (выборка строк из `GRU.GRU_VISTA_TAB` с `FOR UPDATE SKIP LOCKED` до `fetch-size`, нарезка на подпачки по `batch.size`, генерация `requestId`, перевод строк в `IN_PROCESS`), `GruProducerService` (сериализация в JSON, регистрация транзакции, отправка в Kafka, возврат строк в `WAIT` при ошибке отправки), `KafkaProducerSender`, `ProducerStatusService`.
- `service.consumer` — `AppKafkaConsumer` (`KafkaMessageListenerContainer` с `AckMode.MANUAL_IMMEDIATE` и `syncCommits=true`, число экземпляров задаётся `app-adapter.consumer.pool-size`), `GruConsumerService` (проверка идемпотентности по `APP_ADAPTER_TRANS`, аудит входящего сообщения, транзакционное сохранение изменений), `GruValidateService` (сверка событий ответа с отправленными строками; при `status=ERROR` на уровне пачки или неполном списке `entityId` бракуется вся пачка), `ConsumerStatusService`.
- `service.recovery` — `StuckRecordsRecoveryService` (периодическая задача, сбрасывающая зависшие строки `IN_PROCESS` без активной транзакции обратно в `WAIT`).
- `service` — `ChangerRestClient` (HTTP-клиент к `app-changer` для `GET /api/io-msgs/latest`), `KafkaLatencyService` (расчёт задержек доставки через Kafka).
- `monitor`, `metrics` — `KafkaBufferMonitor` (раз в 30 с проверяет заполненность буфера Kafka-продюсера и пишет предупреждение при > 80%), `KafkaClientMetricsBinder` (регистрация метрик Kafka-клиентов в `MeterRegistry`). Бизнес-метрики: `itone_adapter_requests_total`, `itone_adapter_responses_total`, `itone_adapter_response_duration_seconds`, `itone_adapter_rejects_total`.
- `dao`, `repository`, `entity` — MyBatis XML-мапперы (`src/main/resources/mappers/`).

Таблицы БД:

- Схема `ACC_APP_ADAPTER` (управляется Liquibase, `db/changelog/db.changelog-master.yaml`):
  - `APP_ADAPTER_CONFIG` — параметры топиков (`TOPIC_IN`, `TOPIC_OUT`) и флаги активности (`STATUS_IN`, `STATUS_OUT`) для `SYSTEMID = 'GRU'`.
  - `APP_ADAPTER_TRANS` — транзакции пачек (`REQUEST_ID`, статусы `CONSUMER_WAIT`, `CONSUMER_IN_PROCESS`, `SUCCESS`, `ERROR`, `RESP_CODE`, `RESP_DESC`).
  - `APP_ADAPTER_IO_MSGS` — аудит сырых сообщений (`DIR = 'IN' | 'OUT'`, `INS_TS TIMESTAMP(3)`, `NODE_ID`).
- Схема `GRU` (внешняя бизнес-схема):
  - `GRU.GRU_VISTA_TAB` — проводки со статусами `WAIT`, `IN_PROCESS`, `SUCCESS`, `ERROR` и полями баланса `OLDTBAL`, `NEWTBAL`.
  - `GRU.GRU_REJECT_TAB` — реестр отбракованных строк.

Топики Kafka (задаются в `APP_ADAPTER_CONFIG`):

- Исходящий (`TOPIC_OUT`): `gru.balance.request`
- Входящий (`TOPIC_IN`): `gru.balance.response`

## API и эндпоинты

Порт по умолчанию: `8082`. Авторизация на HTTP-эндпоинтах не требуется.

| Метод | Путь | Назначение |
|---|---|---|
| `GET` | `/api/admin/status` | Текущее состояние воркеров (`running`, `producerCount`, `consumerCount`) |
| `GET` | `/api/admin/metrics` | Агрегированная статистика завершённых транзакций из `APP_ADAPTER_TRANS` |
| `GET` | `/api/admin/latency/from-producer` | Задержка доставки `app-adapter` -> Kafka -> `app-changer` |
| `GET` | `/api/admin/latency/from-changer` | Задержка доставки `app-changer` -> Kafka -> `app-adapter` |
| `POST` | `/api/admin/restart` | Перечитывание `APP_ADAPTER_CONFIG` и перезапуск воркеров |
| `POST` | `/api/admin/workers/stop` | Остановка воркеров без остановки HTTP-сервера |
| `POST` | `/api/admin/shutdown` | Корректное завершение JVM (`202 Accepted`) |
| `GET` | `/actuator/health` | Проверка работоспособности Spring Boot Actuator |
| `GET` | `/actuator/prometheus` | Метрики Prometheus (при включении `prometheus` в `management.endpoints.web.exposure.include`, как в конфиге `itone-pipeline`) |

## Конфигурация

Локальный `src/main/resources/application.yaml` настроен на `localhost`:

- Oracle: TNS failover-дескриптор `ORACLE_HOST_PRIMARY` / `ORACLE_HOST_STANDBY` (`localhost:1521`, сервис `ORACLE_SERVICE_NAME=XE`), пользователь `acc_app_adapter`, пароль `root`.
- Kafka: `KAFKA_BROKER_PRIMARY` / `KAFKA_BROKER_STANDBY` (`localhost:9092`), `spring.kafka.consumer.group-id=my-consumer-group`.
- Трейсинг: `TRACING_ENABLED` (`true`), `TRACING_SAMPLING_PROBABILITY` (`1.0`), `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` (`http://localhost:4318/v1/traces`).

Свойства `app-adapter.*`:

| Свойство | По умолчанию | Назначение |
|---|---|---|
| `app-adapter.batch.size` | `100` | Размер подпачки в одном сообщении Kafka |
| `app-adapter.batch.fetch-size` | `10000` | Лимит выборки строк из `GRU_VISTA_TAB` за цикл |
| `app-adapter.batch.timeout.worker.delay` | `1000` | Пауза воркера продюсера (мс) при отсутствии данных или ошибке |
| `app-adapter.recovery.stuck-records.delay` | `300000` | Период проверки зависших строк `IN_PROCESS` (мс) |
| `app-adapter.producer.pool-size` | `2` | Число потоков продюсера |
| `app-adapter.consumer.pool-size` | `2` | Число контейнеров консьюмера |
| `app-adapter.pc.number` | `${PC_NUMBER:161}` | Идентификатор узла (`APP_ADAPTER_IO_MSGS.NODE_ID`) |
| `app-adapter.dynamic.log.path` | `${DYNAMIC_LOG_PATH:./logs/app-adapter}` | Каталог файловых логов |
| `app-adapter.changer.url` | `${CHANGER_URL:http://localhost:8080}` | Базовый URL сервиса `app-changer` |

Интеграция с `sys-config-server` реализована через `ConfigServerEnvironmentPostProcessor` (`META-INF/spring.factories`). Приоритет источников: переменные окружения > `sys-config-server` > локальный `application.yaml`. По умолчанию отключена, активируется при `SYS_CONFIG_ENABLED=true` или заданном `SYS_CONFIG_SERVER_URL`:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `SYS_CONFIG_ENABLED` | `false` | Явное включение/отключение загрузки из конфиг-сервера |
| `SYS_CONFIG_SERVER_URL` | `http://sys-config-server:8080` | Базовый URL `sys-config-server` |
| `SYS_CONFIG_PROFILE` | `docker` | Профиль конфигурации |
| `SYS_CONFIG_APPLICATION` | `app-adapter` | Имя приложения в конфиг-сервере |
| `SYS_CONFIG_RETRIES` | `10` | Количество попыток запроса при старте |
| `SYS_CONFIG_RETRY_DELAY_MS` | `3000` | Задержка между попытками (мс) |
| `SYS_CONFIG_FAIL_FAST` | `true` | Прерывать запуск при недоступности конфиг-сервера |

Логирование настроено в `src/main/resources/file-logback.xml`: вывод в `STDOUT` и ротируемый файл `${app-adapter.dynamic.log.path}/app.log` (ротация по дате и размеру `25MB`, хранение до `3` архивов `.log.gz`, общий лимит `1GB`, уровень `INFO`).

## Локальный запуск

Требуется **JDK 21** (зафиксировано в `build.gradle` через toolchain).

1. Запустите зависимости (Oracle XE на `localhost:1521/XE` со схемами `ACC_APP_ADAPTER` и `GRU`, Apache Kafka на `localhost:9092`). Локальный `docker-compose.yml` описывает только два контейнера самого адаптера (`app-adapter-1` на `8082` и `app-adapter-2` на `8083`) и подключается к внешним Oracle и Kafka в сети `food_bridge`. Для поднятия инфраструктуры из корневого `itone-pipeline`:

   ```bash
   docker compose -f docker-compose-config.yaml up -d oracle kafka
   ```

   Для запуска контейнеров самого адаптера через локальный `docker-compose.yml`:

   ```bash
   docker network create food_bridge
   cp .env.example .env
   docker compose up -d --build
   ```

2. Запустите сервис локально через Gradle (Linux/macOS):

   ```bash
   ./gradlew bootRun
   ```

   Windows (PowerShell):

   ```powershell
   .\gradlew.bat bootRun
   ```

   Чтобы дополнительно открыть `/actuator/prometheus` при локальном запуске:

   ```bash
   ./gradlew bootRun --args='--management.endpoints.web.exposure.include=health,info,metrics,prometheus'
   ```

3. Проверьте состояние сервиса и метрики:

   ```bash
   curl http://localhost:8082/actuator/health
   curl http://localhost:8082/api/admin/status
   curl http://localhost:8082/actuator/prometheus
   ```

## Тестирование

Требуется **JDK 21**. Testcontainers и Docker не требуются: модульные и интеграционные тесты работают на in-memory H2 (`MODE=Oracle`) с отключённым Liquibase и моками внешних зависимостей.

- Модульные тесты (с генерацией отчёта JaCoCo):

  ```bash
  ./gradlew test
  ```

- Интеграционные тесты (`src/IntegrationTest`):

  ```bash
  ./gradlew integrationTest
  ```

- Полный прогон:

  ```bash
  ./gradlew test integrationTest
  ```

На Windows используйте `.\gradlew.bat` вместо `./gradlew`.
