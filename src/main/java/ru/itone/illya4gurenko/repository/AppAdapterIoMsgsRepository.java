package ru.itone.illya4gurenko.repository;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import ru.itone.illya4gurenko.entity.AppAdapterIoMsgs;
import ru.itone.illya4gurenko.entity.enums.Dir;

import java.util.List;

/**
 * MyBatis-репозиторий для таблицы аудита сообщений ввода-вывода APP_ADAPTER_IO_MSGS.
 */
@Mapper
public interface AppAdapterIoMsgsRepository {

    /**
     * Сохраняет запись входящего или исходящего JSON-сообщения.
     */
    void save(AppAdapterIoMsgs ioMsgs);

    /**
     * Возвращает полный список записей аудита сообщений.
     */
    List<AppAdapterIoMsgs> findAll();

    /**
     * Ищет запись аудита по идентификатору запроса и направлению сообщения.
     */
    AppAdapterIoMsgs findByRequestIdAndDir(@Param("requestId") String requestId,
                                           @Param("dir") Dir dir);
}
