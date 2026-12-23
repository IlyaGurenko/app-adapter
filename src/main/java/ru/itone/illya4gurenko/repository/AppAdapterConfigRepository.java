package ru.itone.illya4gurenko.repository;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import ru.itone.illya4gurenko.entity.AppAdapterConfig;

import java.util.List;

/**
 * MyBatis-репозиторий для работы с таблицей конфигурации адаптера APP_ADAPTER_CONFIG.
 */
@Mapper
public interface AppAdapterConfigRepository {

    /**
     * Сохраняет новую запись конфигурации адаптера.
     */
    void save(AppAdapterConfig config);

    /**
     * Ищет конфигурацию адаптера по идентификатору системы.
     */
    AppAdapterConfig findBySystemId(@Param("systemId") String systemId);

    /**
     * Возвращает список всех записей конфигурации адаптера.
     */
    List<AppAdapterConfig> findAll();
}
