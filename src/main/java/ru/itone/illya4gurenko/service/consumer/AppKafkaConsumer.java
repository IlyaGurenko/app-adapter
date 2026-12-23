package ru.itone.illya4gurenko.service.consumer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Scope;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.stereotype.Component;

/**
 * Прототип-компонент контейнера Kafka-консьюмера с ручным немедленным подтверждением смещений.
 */
@Component
@Scope("prototype")
@RequiredArgsConstructor
@Slf4j
public class AppKafkaConsumer {

    private final ConsumerFactory<String, String> consumerFactory;
    private KafkaMessageListenerContainer<String, String> container;
    private int consumerId;

    /**
     * Запускает слушатель Kafka для указанного топика и передает входящие сообщения целевому обработчику.
     */
    public void start(
            String topicIn,
            int consumerId,
            MessageConsumer messageConsumer
    ) {
        this.consumerId = consumerId;

        log.info("Starting Kafka consumer: consumerId={}, topic={}", consumerId, topicIn);

        ContainerProperties properties = new ContainerProperties(topicIn);
        properties.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        properties.setSyncCommits(true);

        properties.setMessageListener(
                (AcknowledgingMessageListener<String, String>) (record, acknowledgment) -> {
                    log.debug("Received Kafka message: consumerId={}, topic={}, partition={}, offset={}, key={}",
                            consumerId, record.topic(), record.partition(), record.offset(), record.key());
                    try {
                        messageConsumer.consume(record.value());

                        acknowledgment.acknowledge();
                        log.info("Processed and acknowledged Kafka message: consumerId={}, topic={}, partition={}, offset={}",
                                consumerId, record.topic(), record.partition(), record.offset());

                    } catch (RuntimeException e) {
                        log.error("Failed to process Kafka message: consumerId={}, topic={}, partition={}, offset={}",
                                consumerId, record.topic(), record.partition(), record.offset(), e);
                        throw e;
                    }
                }
        );

        container = new KafkaMessageListenerContainer<>(consumerFactory, properties);
        container.setBeanName("kafka-listener-" + topicIn + "-" + consumerId);
        container.start();

        log.info("Kafka consumer container started: consumerId={}, topic={}", consumerId, topicIn);
    }

    /**
     * Останавливает контейнер слушателя Kafka.
     */
    public void stop() {
        if (container != null) {
            log.info("Stopping Kafka consumer: consumerId={}", consumerId);
            container.stop();
            log.info("Kafka consumer stopped: consumerId={}", consumerId);
        }
    }
}
