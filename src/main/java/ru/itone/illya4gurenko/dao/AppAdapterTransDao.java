package ru.itone.illya4gurenko.dao;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import ru.itone.illya4gurenko.controller.dto.ConsumerMetricsResponse;
import ru.itone.illya4gurenko.entity.AppAdapterTrans;
import ru.itone.illya4gurenko.repository.AppAdapterTransRepository;

/**
 * Слой доступа к транзакционному журналу батчей APP_ADAPTER_TRANS.
 */
@Component
@RequiredArgsConstructor
public class AppAdapterTransDao {

    private final AppAdapterTransRepository repository;

    /**
     * Сохраняет запись о сформированном пакете запроса.
     */
    public void save(AppAdapterTrans trans) {
        repository.save(trans);
    }

    /**
     * Обновляет статус, код и описание результата обработки транзакции.
     */
    public void updateStatus(AppAdapterTrans trans) {
        repository.updateStatus(trans);
    }

    /**
     * Ищет запись транзакции по уникальному идентификатору запроса.
     */
    public AppAdapterTrans findByRequestId(String requestId) {
        return repository.findByRequestId(requestId);
    }

    /**
     * Возвращает агрегированные метрики времени обработки завершенных транзакций.
     */
    public ConsumerMetricsResponse getMetrics() {
        return repository.calculateMetrics();
    }
}
