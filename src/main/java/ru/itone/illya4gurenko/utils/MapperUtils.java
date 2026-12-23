package ru.itone.illya4gurenko.utils;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import ru.itone.illya4gurenko.dto.ConsumerKafkaDto;
import ru.itone.illya4gurenko.dto.ProducerKafkaDto;

/**
 * Утилитарный компонент для сериализации и десериализации DTO-объектов Kafka в JSON и обратно.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class MapperUtils {

    private final ObjectMapper objectMapper;

    /**
     * Сериализует объект ProducerKafkaDto в JSON-строку для отправки в Kafka.
     */
    public String tryMappingToStr(ProducerKafkaDto curDto) {
        try {
            String json = objectMapper.writeValueAsString(curDto);
            log.debug("Serialized ProducerKafkaDto: requestId={}, length={}",
                    curDto != null ? curDto.getRequestId() : null, json.length());
            return json;
        } catch (Exception e) {
            log.error("Failed to serialize ProducerKafkaDto: requestId={}",
                    curDto != null ? curDto.getRequestId() : null, e);
            return "";
        }
    }

    /**
     * Десериализует входящую JSON-строку из Kafka в объект ConsumerKafkaDto.
     */
    public ConsumerKafkaDto tryMappingToConsumerKafkaDto(String json) {
        try {
            return objectMapper.readValue(json, ConsumerKafkaDto.class);
        } catch (Exception e) {
            log.error("Failed to deserialize ConsumerKafkaDto: payload={}", json, e);
            return null;
        }
    }

    /**
     * Десериализует сохраненную в БД JSON-строку обратно в объект ProducerKafkaDto для сверки.
     */
    public ProducerKafkaDto tryMappingToProducerKafkaDto(String json) {
        try {
            return objectMapper.readValue(json, ProducerKafkaDto.class);
        } catch (Exception e) {
            log.error("Failed to deserialize ProducerKafkaDto from stored JSON", e);
            return null;
        }
    }
}
