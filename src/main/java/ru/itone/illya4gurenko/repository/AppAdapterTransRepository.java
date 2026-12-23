package ru.itone.illya4gurenko.repository;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import ru.itone.illya4gurenko.controller.dto.ConsumerMetricsResponse;
import ru.itone.illya4gurenko.entity.AppAdapterTrans;

import java.util.List;

/**
 * MyBatis-репозиторий для учета транзакций обработки пакетов в таблице APP_ADAPTER_TRANS.
 */
@Mapper
public interface AppAdapterTransRepository {

    /**
     * Сохраняет новую запись транзакции при отправке пакета данных.
     */
    void save(AppAdapterTrans trans);

    /**
     * Возвращает список всех транзакций адаптера.
     */
    List<AppAdapterTrans> findAll();

    /**
     * Обновляет статус, код и описание результата обработки транзакции.
     */
    void updateStatus(AppAdapterTrans trans);

    /**
     * Ищет транзакцию по уникальному идентификатору запроса.
     */
    AppAdapterTrans findByRequestId(@Param("requestId") String requestId);

    /**
     * Вычисляет агрегированные метрики времени обработки завершенных транзакций.
     */
    ConsumerMetricsResponse calculateMetrics();
}
