package ru.itone.illya4gurenko.service.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Компонент синхронной отправки строковых сообщений в Apache Kafka с ожиданием подтверждения доставки.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class KafkaProducerSender {

    private final KafkaTemplate<String, String> kafkaTemplate;

    /**
     * Отправляет сообщение в указанный топик Kafka и ожидает подтверждения от брокера в пределах таймаута.
     */
    public void send(String topic, String key, String payload) {
        try {
            SendResult<String, String> res = kafkaTemplate.send(topic, key, payload)
                    .get(5, TimeUnit.SECONDS);
            log.debug("Produced Kafka record: topic={}, partition={}, offset={}, key={}",
                    topic, res.getRecordMetadata().partition(), res.getRecordMetadata().offset(), key);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while sending Kafka record: topic={}, key={}", topic, key, e);
            throw new RuntimeException("Kafka thread interrupted", e);
        } catch (Exception e) {
            log.error("Failed to send Kafka record: topic={}, key={}", topic, key, e);
            throw new RuntimeException(e.getMessage(), e);
        }
    }
}
